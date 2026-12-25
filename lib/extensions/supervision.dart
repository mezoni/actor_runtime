import 'dart:async';
import 'dart:math';

import '../actors.dart';

/// Builds a transparent proxy-supervisor [Behavior] that spawns and monitors a
/// managed child actor created by [childFactory].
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

    machine.stashMessage(rawMsg as Msg);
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

    machine.forwardToChild(rawMsg as Msg);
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

/// Supervision strategy that restarts a crashed child after an exponentially
/// increasing delay with optional random jitter, buffering incoming messages
/// while awaiting restart.
final class BackoffRestartStrategy extends SupervisionStrategy {
  /// Initial delay before the first restart attempt.
  final Duration minBackoff;

  /// Upper bound on the computed backoff delay between restart attempts.
  final Duration maxBackoff;

  /// Non-negative jitter factor (e.g., `0.2` adds up to +20% random variance)
  /// applied to prevent synchronized thundering-herd restarts.
  final double randomFactor;

  /// Optional maximum number of consecutive restart attempts before the
  /// supervisor gives up and stops (`null` allows unlimited restarts).
  final int? maxRestarts;

  /// Duration of crash-free operation required after a restart before the
  /// exponential backoff attempt counter resets to zero.
  final Duration resetAfter;

  /// Creates a [BackoffRestartStrategy] with exponential delay parameters.
  const BackoffRestartStrategy({
    this.minBackoff = const Duration(milliseconds: 100),
    this.maxBackoff = const Duration(seconds: 10),
    this.randomFactor = 0.2,
    this.maxRestarts,
    this.resetAfter = const Duration(seconds: 5),
  });
}

/// Supervision strategy that propagates a child's failure upward by rethrowing
/// the original uncaught exception with its stack trace from the supervisor.
///
/// Causes the supervisor itself to terminate with [Crashed], allowing a higher
/// ancestor or DeathWatch observer to decide how to handle the failure.
final class EscalateStrategy extends SupervisionStrategy {
  /// Creates an [EscalateStrategy].
  const EscalateStrategy();
}

/// Supervision strategy that immediately respawns a crashed child actor,
/// optionally enforcing a sliding-window restart rate limit.
final class RestartStrategy extends SupervisionStrategy {
  /// Optional maximum number of restarts permitted within [withinTimeRange]
  /// before the supervisor stops (`null` allows unlimited restarts).
  final int? maxRestarts;

  /// Sliding time window used to evaluate the [maxRestarts] rate limit.
  final Duration withinTimeRange;

  /// Creates an immediate [RestartStrategy] with an optional sliding-window
  /// restart limit.
  const RestartStrategy({
    this.maxRestarts,
    this.withinTimeRange = const Duration(seconds: 10),
  });
}

/// Supervision strategy that permanently stops the supervisor without
/// restarting whenever the supervised child crashes.
final class StopStrategy extends SupervisionStrategy {
  /// Creates a [StopStrategy].
  const StopStrategy();
}

/// Sealed base hierarchy defining how a supervisor reacts when its managed
/// child actor terminates due to an unhandled exception ([Crashed]).
sealed class SupervisionStrategy {
  /// Base constant constructor for supervision strategies.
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
  final StashBuffer<Msg> _stash;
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
  }) : _stash = StashBuffer<Msg>(capacity: stashCapacity);

  void completeBackoffRestart() {
    _restartTimer = null;
    spawnChild();
    ctx.sendAll(_activeChild, _stash.drain());
  }

  void forwardToChild(Msg msg) {
    ctx.send(_activeChild, msg);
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

  void stashMessage(Msg msg) {
    _stash.enqueue(msg);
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
    _stash.clear();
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
        ctx.system.log(
          '[Supervisor] ${ctx.self} stopping after child crash: $error',
        );

        _dispose();
        return _SupervisorDecision.stopSupervisor;

      case EscalateStrategy():
        ctx.system.log(
          '[Supervisor] ${ctx.self} escalating child crash: $error',
        );
        _dispose();
        Error.throwWithStackTrace(error, stackTrace);

      case RestartStrategy():
        final cfg = strategy as RestartStrategy;
        if (_exceedsRestartWindow(cfg)) {
          ctx.system.log(
            '[Supervisor] ${ctx.self} exceeded maxRestarts (${cfg.maxRestarts}); stopping.',
          );

          _dispose();
          return _SupervisorDecision.stopSupervisor;
        }

        ctx.system.log(
          '[Supervisor] ${ctx.self} restarting $childName immediately after crash: $error',
        );

        spawnChild();
        return _SupervisorDecision.stayRunning;

      case BackoffRestartStrategy():
        final cfg = strategy as BackoffRestartStrategy;
        final maxAttempts = cfg.maxRestarts;
        if (maxAttempts != null && _backoffAttempt >= maxAttempts) {
          ctx.system.log(
            '[Supervisor] ${ctx.self} exceeded backoff maxRestarts ($maxAttempts); stopping.',
          );
          _dispose();
          return _SupervisorDecision.stopSupervisor;
        }

        final delay = _computeBackoffDelay(cfg);
        _backoffAttempt++;
        ctx.system.log(
          '[Supervisor] ${ctx.self} scheduling restart #$_backoffAttempt for $childName in $delay ($error)',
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

/// Supervision spawning extensions on [ActorContext].
extension SupervisedActorContextExtension<ParentMsg>
    on ActorContext<ParentMsg> {
  /// Spawns a supervised child actor named [name] owned by this actor ([self]),
  /// wrapping [factory] with the given [strategy] and [stashCapacity].
  ///
  /// Returns a stable [ActorRef<Msg>] pointing to the supervisor proxy so callers
  /// remain unaffected when the underlying child incarnation restarts.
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

/// Supervision spawning extensions on [ActorSystem].
extension SupervisedActorSystemExtension on ActorSystem {
  /// Spawns a root-level supervised actor named [name], wrapping [factory] with
  /// the given [strategy] and [stashCapacity].
  ///
  /// Returns a stable [ActorRef<Msg>] pointing to the supervisor proxy so callers
  /// remain unaffected when the underlying child incarnation restarts.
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
