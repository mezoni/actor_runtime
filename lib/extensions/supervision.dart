import 'dart:async';
import 'dart:math';

import '../actors.dart';

/// Builds a transparent proxy-supervisor [Behavior] that spawns, monitors,
/// and manages the lifecycle of a child actor created by [childFactory] under
/// [strategy].
///
/// The supervisor preserves a stable external [ActorRef] across child restarts
/// and coordinates failure handling inside [ctx]:
/// - **Child naming:** Names each spawned incarnation using [childNameBuilder]
///   (or defaults to a generation-suffixed [childName] on subsequent restarts).
/// - **Failure handling:** Watches the active child via `DeathWatch`. When the
///   child crashes, applies [strategy] (defaults to [RestartStrategy]):
///   - [StopStrategy]: Terminates the supervisor immediately.
///   - [EscalateStrategy]: Propagates the failure upward by crashing the
///     supervisor itself.
///   - [RestartStrategy]: Respawns the child immediately while enforcing
///     sliding-window restart rate limits via the system scheduler clock.
///   - [BackoffRestartStrategy]: Delays respawn using exponential backoff
///     (with optional jitter seeded by [random]), stashing incoming messages in
///     a bounded buffer up to [stashCapacity] and replaying them once the new
///     child incarnation starts.
/// - **Clean shutdown:** Cancels any pending backoff or reset timers when the
///   supervisor stops.
Behavior<Object?> createSupervisedBehavior<Msg>(
  ActorContext<Object?> ctx, {
  required String childName,
  required Behavior<Msg> Function(ActorContext<Msg> ctx) childFactory,
  SupervisionStrategy strategy = const RestartStrategy(),
  int stashCapacity = 256,
  Random? random,
  ChildNameBuilder? childNameBuilder,
}) {
  if (stashCapacity <= 0) {
    throw ArgumentError.value(
      stashCapacity,
      'stashCapacity',
      'Must be greater than zero.',
    );
  }

  _validateStrategy(strategy);
  final machine = _SupervisorMachine<Msg>(
    ctx,
    childName: childName,
    childFactory: childFactory,
    strategy: strategy,
    stashCapacity: stashCapacity,
    random: random ?? Random(),
    childNameBuilder: childNameBuilder ?? defaultChildName,
  );

  machine.spawnChild();
  late final Behavior<Object?> runningState;
  late final Behavior<Object?> restartingState;
  restartingState = Behavior<Object?>((rawMsg) {
    if (rawMsg is _RestartChildTick) {
      machine.completeBackoffRestart();
      return runningState;
    }

    if (rawMsg is _ResetBackoffTick || rawMsg is _ChildTerminated<Msg>) {
      return Behavior.same();
    }

    machine.stashEnvelope(ctx.envelope);
    return Behavior.same();
  });

  runningState = Behavior<Object?>((rawMsg) {
    if (rawMsg is _ResetBackoffTick) {
      machine.resetBackoff();
      return Behavior.same();
    }

    if (rawMsg is _ChildTerminated<Msg>) {
      final decision = machine.onChildTerminated(rawMsg.signal);
      return switch (decision) {
        _SupervisorDecision.stayRunning => Behavior.same(),
        _SupervisorDecision.enterRestarting => restartingState,
        _SupervisorDecision.stopSupervisor => Behavior.stopped(),
      };
    }

    machine.forwardToChild(ctx.envelope);
    return Behavior.same();
  });

  return runningState;
}

void _validateStrategy(SupervisionStrategy strategy) {
  switch (strategy) {
    case StopStrategy():
    case EscalateStrategy():
      return;

    case RestartStrategy(:final maxRestarts, :final withinTimeRange):
      if (maxRestarts != null && maxRestarts <= 0) {
        throw ArgumentError.value(
          maxRestarts,
          'maxRestarts',
          'Must be greater than zero when specified.',
        );
      }

      if (withinTimeRange.isNegative || withinTimeRange == Duration.zero) {
        throw ArgumentError.value(
          withinTimeRange,
          'withinTimeRange',
          'Must be a positive duration.',
        );
      }

    case BackoffRestartStrategy(
        :final minBackoff,
        :final maxBackoff,
        :final randomFactor,
        :final maxRestarts,
        :final resetAfter,
      ):
      if (minBackoff.isNegative) {
        throw ArgumentError.value(
          minBackoff,
          'minBackoff',
          'Must not be negative.',
        );
      }

      if (maxBackoff < minBackoff) {
        throw ArgumentError.value(
          maxBackoff,
          'maxBackoff',
          'Must be greater than or equal to minBackoff.',
        );
      }

      if (randomFactor < 0) {
        throw ArgumentError.value(
          randomFactor,
          'randomFactor',
          'Must not be negative.',
        );
      }

      if (maxRestarts != null && maxRestarts <= 0) {
        throw ArgumentError.value(
          maxRestarts,
          'maxRestarts',
          'Must be greater than zero when specified.',
        );
      }

      if (resetAfter.isNegative || resetAfter == Duration.zero) {
        throw ArgumentError.value(
          resetAfter,
          'resetAfter',
          'Must be a positive duration.',
        );
      }
  }
}

/// Supervision strategy that restarts a crashed child actor after an
/// exponentially increasing delay with optional random jitter, stashing
/// incoming messages while awaiting respawn.
///
/// Ideal for actors managing external resources (such as database connections,
/// remote network peers, or hardware devices) where immediate tight-loop
/// restarts would overwhelm the downstream service. Incoming messages received
/// during the backoff window are buffered in a bounded stash and replayed in
/// order once the new child incarnation starts.
final class BackoffRestartStrategy extends SupervisionStrategy {
  /// Base delay before the first restart attempt (`attempt == 0`).
  ///
  /// Subsequent attempts double this duration (`minBackoff * 2^attempt`) up
  /// to [maxBackoff].
  final Duration minBackoff;

  /// Upper bound capping the exponential backoff delay between consecutive
  /// restart attempts.
  final Duration maxBackoff;

  /// Non-negative jitter factor (for example, `0.2` adds up to `+20%` random
  /// variance) applied to desynchronize concurrent restarts and prevent
  /// thundering-herd spikes.
  final double randomFactor;

  /// Optional maximum number of consecutive restart attempts before the
  /// supervisor stops permanently (`null` allows unlimited restarts).
  final int? maxRestarts;

  /// Duration of continuous crash-free execution required after a restart
  /// before the exponential backoff counter resets to zero.
  final Duration resetAfter;

  /// Creates a [BackoffRestartStrategy] with configurable exponential backoff,
  /// jitter, restart ceiling, and health-reset thresholds.
  const BackoffRestartStrategy({
    this.minBackoff = const Duration(milliseconds: 100),
    this.maxBackoff = const Duration(seconds: 10),
    this.randomFactor = 0.2,
    this.maxRestarts,
    this.resetAfter = const Duration(seconds: 5),
  });
}

/// Supervision strategy that propagates a child actor's failure upward by
/// rethrowing the original uncaught exception with its preserved stack trace
/// from the supervisor.
///
/// Causes the supervisor itself to terminate with [Crashed], delegating
/// recovery decisions to an enclosing supervisor, higher-level ancestor, or
/// `DeathWatch` observer.
final class EscalateStrategy extends SupervisionStrategy {
  /// Creates an [EscalateStrategy] instance.
  const EscalateStrategy();
}

/// Supervision strategy that immediately respawns a crashed child actor,
/// optionally enforcing a sliding-window restart rate limit.
///
/// Tracks crash timestamps against the monotonic system scheduler clock
/// (`Scheduler.now`). If the number of restarts within [withinTimeRange]
/// exceeds [maxRestarts], the supervisor stops permanently instead of entering
/// an unbounded crash loop.
final class RestartStrategy extends SupervisionStrategy {
  /// Optional maximum number of restarts permitted within [withinTimeRange]
  /// before the supervisor gives up and stops (`null` allows unlimited
  /// immediate restarts).
  final int? maxRestarts;

  /// Sliding time window over which [maxRestarts] is evaluated using the
  /// scheduler's monotonic clock.
  final Duration withinTimeRange;

  /// Creates an immediate [RestartStrategy] with an optional sliding-window
  /// restart rate limit.
  const RestartStrategy({
    this.maxRestarts,
    this.withinTimeRange = const Duration(seconds: 10),
  });
}

/// Supervision strategy that permanently stops the supervisor without
/// attempting a restart whenever the supervised child actor crashes.
///
/// Useful when a child actor represents a single-execution task or
/// unrecoverable session whose failure should cleanly terminate the entire
/// supervised subtree rather than respawn.
final class StopStrategy extends SupervisionStrategy {
  /// Creates a [StopStrategy] instance.
  const StopStrategy();
}

/// Sealed base hierarchy defining how a supervisor reacts when its managed
/// child actor terminates due to an unhandled exception ([Crashed]).
///
/// Choose one of the built-in strategies to control fault recovery:
/// - [RestartStrategy]: Respawns the child immediately, with optional
///   sliding-window rate limits.
/// - [BackoffRestartStrategy]: Delays respawns with exponential backoff and
///   jitter while stashing incoming messages.
/// - [StopStrategy]: Terminates the supervisor permanently on child failure.
/// - [EscalateStrategy]: Rethrows the child's uncaught error upward so an
///   enclosing supervisor or ancestor can handle it.
sealed class SupervisionStrategy {
  /// Base constructor for [SupervisionStrategy] subclasses.
  const SupervisionStrategy();
}

final class _ChildTerminated<Msg> {
  final ActorTerminated<Msg> signal;

  const _ChildTerminated(this.signal);
}

final class _ResetBackoffTick {
  const _ResetBackoffTick();
}

final class _RestartChildTick {
  const _RestartChildTick();
}

enum _SupervisorDecision {
  stayRunning,
  enterRestarting,
  stopSupervisor,
}

final class _SupervisorMachine<Msg> {
  final ActorContext<Object?> ctx;
  final String childName;
  final Behavior<Msg> Function(ActorContext<Msg> ctx) childFactory;
  final SupervisionStrategy strategy;
  final Random random;
  final StashBuffer<Envelope> _stash;
  final ChildNameBuilder childNameBuilder;

  final List<Duration> _recentCrashTimes = [];
  int _backoffAttempt = 0;
  int _generation = 0;
  late ActorRef<Msg> _activeChild;
  Timer? _restartTimer;
  Timer? _resetBackoffTimer;

  _SupervisorMachine(
    this.ctx, {
    required this.childName,
    required this.childFactory,
    required this.strategy,
    required int stashCapacity,
    required this.random,
    required this.childNameBuilder,
  }) : _stash = StashBuffer<Envelope>(capacity: stashCapacity);

  void completeBackoffRestart() {
    _restartTimer = null;
    spawnChild();
    for (final envelope in _stash.drain()) {
      ctx.system.sendEnvelope(_activeChild, envelope);
    }
  }

  void forwardToChild(Envelope envelope) {
    ctx.system.sendEnvelope(_activeChild, envelope);
  }

  _SupervisorDecision onChildTerminated(ActorTerminated<Msg> signal) {
    if (signal.ref != _activeChild) {
      return _SupervisorDecision.stayRunning;
    }

    switch (signal.reason) {
      case StoppedGracefully():
      case ForcefullyStopped():
        _dispose();
        return _SupervisorDecision.stopSupervisor;

      case Crashed(:final error, :final stackTrace):
        return _handleCrash(error, stackTrace);
    }
  }

  void resetBackoff() {
    _resetBackoffTimer = null;
    _backoffAttempt = 0;
  }

  void spawnChild() {
    _generation++;
    _activeChild =
        ctx.spawn<Msg>(childNameBuilder(childName, _generation), childFactory);
    ctx.watch<Msg>(
      target: _activeChild,
      onTerminated: _ChildTerminated<Msg>.new,
    );

    if (strategy case BackoffRestartStrategy(:final resetAfter)
        when _backoffAttempt > 0) {
      _scheduleBackoffReset(resetAfter);
    }
  }

  void stashEnvelope(Envelope envelope) {
    EnvelopeAccessor.setContext(envelope, null);
    _stash.enqueue(envelope);
  }

  void _cancelBackoffReset() {
    _resetBackoffTimer?.cancel();
    _resetBackoffTimer = null;
  }

  void _cancelRestartTimer() {
    _restartTimer?.cancel();
    _restartTimer = null;
  }

  Duration _computeBackoffDelay(BackoffRestartStrategy cfg) {
    final exp = min(_backoffAttempt, 30);
    final rawMs = cfg.minBackoff.inMilliseconds * (1 << exp);
    final cappedMs = min(rawMs, cfg.maxBackoff.inMilliseconds);
    if (cfg.randomFactor <= 0) {
      return Duration(milliseconds: cappedMs);
    }

    final jitterRange = (cappedMs * cfg.randomFactor).round();
    final jitter = jitterRange > 0 ? random.nextInt(jitterRange + 1) : 0;

    return Duration(
      milliseconds: min(cappedMs + jitter, cfg.maxBackoff.inMilliseconds),
    );
  }

  void _dispose() {
    _cancelRestartTimer();
    _cancelBackoffReset();
    for (final env in _stash.drain()) {
      final payload = EnvelopeAccessor.getPayload(env);
      ctx.logger.logInfo(
        'Supervisor',
        '${payload.runtimeType} for ${ctx.self} dropped (reason: supervisor stopped).',
        tag: 'DeadLetter',
      );
    }
  }

  bool _exceedsRestartWindow(RestartStrategy cfg) {
    final limit = cfg.maxRestarts;
    if (limit == null) {
      return false;
    }

    final now = ctx.system.now;
    _recentCrashTimes.removeWhere((ts) => (now - ts) > cfg.withinTimeRange);
    _recentCrashTimes.add(now);
    return _recentCrashTimes.length > limit;
  }

  _SupervisorDecision _handleCrash(Object error, StackTrace stackTrace) {
    _cancelBackoffReset();
    switch (strategy) {
      case StopStrategy():
        ctx.logger.logError(
          'Supervisor',
          '${ctx.self} stopping after child crash.',
          tag: 'Crash',
          error: error,
          stackTrace: stackTrace,
        );

        _dispose();
        return _SupervisorDecision.stopSupervisor;

      case EscalateStrategy():
        ctx.logger.logError(
          'Supervisor',
          '${ctx.self} escalating child crash.',
          tag: 'Escalate',
          error: error,
          stackTrace: stackTrace,
        );

        _dispose();
        Error.throwWithStackTrace(error, stackTrace);

      case RestartStrategy():
        final cfg = strategy as RestartStrategy;
        if (_exceedsRestartWindow(cfg)) {
          ctx.logger.logError(
            'Supervisor',
            '${ctx.self} exceeded maxRestarts (${cfg.maxRestarts}); stopping.',
            tag: 'MaxRestarts',
            error: error,
            stackTrace: stackTrace,
          );

          _dispose();
          return _SupervisorDecision.stopSupervisor;
        }

        ctx.logger.logWarning(
          'Supervisor',
          '${ctx.self} restarting $childName immediately after crash.',
          tag: 'Restart',
          error: error,
          stackTrace: stackTrace,
        );

        spawnChild();
        return _SupervisorDecision.stayRunning;

      case BackoffRestartStrategy():
        final cfg = strategy as BackoffRestartStrategy;
        final maxAttempts = cfg.maxRestarts;
        if (maxAttempts != null && _backoffAttempt >= maxAttempts) {
          ctx.logger.logError(
            'Supervisor',
            '${ctx.self} exceeded backoff maxRestarts ($maxAttempts); stopping.',
            tag: 'MaxRestarts',
            error: error,
            stackTrace: stackTrace,
          );
          _dispose();
          return _SupervisorDecision.stopSupervisor;
        }

        final delay = _computeBackoffDelay(cfg);
        _backoffAttempt++;
        ctx.logger.logWarning(
          'Supervisor',
          '${ctx.self} scheduling restart #$_backoffAttempt for $childName in $delay.',
          tag: 'BackoffRestart',
          error: error,
          stackTrace: stackTrace,
        );

        _scheduleRestart(delay);
        return _SupervisorDecision.enterRestarting;
    }
  }

  void _scheduleBackoffReset(Duration delay) {
    _cancelBackoffReset();
    _resetBackoffTimer = ctx.scheduleSelf(const _ResetBackoffTick(), delay);
  }

  void _scheduleRestart(Duration delay) {
    _cancelRestartTimer();
    _restartTimer = ctx.scheduleSelf(const _RestartChildTick(), delay);
  }
}

/// Convenience extension on [ActorContext] for spawning supervised child actors
/// from inside a parent actor's [Behavior].
extension SupervisedActorContextExtension<ParentMsg>
    on ActorContext<ParentMsg> {
  /// Spawns a supervised child actor named [name] owned by this actor (`self`),
  /// wrapping [factory] with the specified fault-recovery [strategy].
  ///
  /// Returns a stable [ActorRef] for messages of type [Msg] pointing to the
  /// supervisor proxy so external callers and peer actors keep a valid
  /// reference across child restarts:
  /// - [strategy]: Determines how child crashes are handled (defaults to
  ///   [RestartStrategy]).
  /// - [stashCapacity]: Maximum number of incoming messages buffered while
  ///   awaiting a delayed respawn under [BackoffRestartStrategy].
  /// - [random]: Optional random source used for backoff jitter calculation.
  /// - [childNameBuilder]: Optional callback customizing the name assigned to
  ///   each restarted child incarnation.
  ActorRef<Msg> spawnSupervised<Msg>(
    String name,
    BehaviorFactory<Msg> factory, {
    SupervisionStrategy strategy = const RestartStrategy(),
    int stashCapacity = 256,
    Random? random,
    ChildNameBuilder? childNameBuilder,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) {
        return createSupervisedBehavior<Msg>(
          ctx,
          childName: name,
          childFactory: factory,
          strategy: strategy,
          stashCapacity: stashCapacity,
          random: random,
          childNameBuilder: childNameBuilder,
        );
      },
    );

    return ActorRef<Msg>.castFrom(ref);
  }
}

/// Convenience extension on [ActorSystem] for spawning root-level supervised
/// actors at the top of the actor hierarchy.
extension SupervisedActorSystemExtension on ActorSystem {
  /// Spawns a root-level supervised actor named [name] on this [ActorSystem],
  /// wrapping [factory] with the specified fault-recovery [strategy].
  ///
  /// Returns a stable [ActorRef<Msg>] pointing to the supervisor proxy so
  /// external callers and peer actors keep a valid reference across child
  /// restarts:
  /// - [strategy]: determines how child crashes are handled (defaults to
  ///   [RestartStrategy]).
  /// - [stashCapacity]: maximum number of incoming messages buffered while
  ///   awaiting a delayed respawn under [BackoffRestartStrategy].
  /// - [random]: optional random source used for backoff jitter calculation.
  /// - [childNameBuilder]: optional callback customizing the name assigned to
  ///   each restarted child incarnation.
  ActorRef<Msg> spawnSupervised<Msg>(
    String name,
    BehaviorFactory<Msg> factory, {
    SupervisionStrategy strategy = const RestartStrategy(),
    int stashCapacity = 256,
    Random? random,
    ChildNameBuilder? childNameBuilder,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) {
        return createSupervisedBehavior<Msg>(
          ctx,
          childName: name,
          childFactory: factory,
          strategy: strategy,
          stashCapacity: stashCapacity,
          random: random,
          childNameBuilder: childNameBuilder,
        );
      },
    );

    return ActorRef<Msg>.castFrom(ref);
  }
}
