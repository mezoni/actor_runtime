import 'package:meta/meta.dart';

import '_actor_lifecycle_service.dart';
import '_ask_service.dart';
import '_effective_set.dart';
import '_time.dart';
import 'actor_context.dart';
import 'actor_ref.dart';
import 'behavior.dart';
import 'envelope.dart';
import 'logger.dart';
import 'scheduler.dart';
import 'termination.dart';

/// Internal runtime state container for a single active actor incarnation.
///
/// Tracks the actor's current [behavior], child ownership set, active timers,
/// idle watchdog, and causal precursor event ID.
@internal
final class ActorCell {
  /// Reference identifying the actor owned by this cell.
  final AnyActorRef self;

  /// Execution context bound to this actor incarnation.
  final ActorContext<Object?> context;

  /// Scheduler used for single-shot delayed deliveries and idle watchdogs.
  final Scheduler scheduler;

  final AskService askService;

  final ActorLifecycleService lifecycleService;

  /// Reference to the parent actor that spawned this actor, or `null` if root.
  final AnyActorRef? parent;

  /// Optional inactivity duration after which this actor stops automatically.
  final Duration? idleTimeout;

  /// Current active behavior state processing incoming messages.
  AnyBehavior behavior;

  /// Monotonic ID of the most recent [ActorEvent] processed by this actor
  /// (or its creation event ID before receiving any messages), serving as the
  /// causal precursor (`P`) for the next event.
  int? lastEventId;

  EffectiveSet<AnyActorRef>? _children;
  EffectiveSet<Timer>? _timers;
  Timer? _idleTimer;
  bool _isDisposed = false;
  final Logger logger;

  /// Creates an internal [ActorCell] bound to [self] with initial [behavior].
  ActorCell({
    required this.self,
    required this.context,
    required this.scheduler,
    required this.behavior,
    required this.askService,
    required this.lifecycleService,
    required this.logger,
    this.parent,
    this.lastEventId,
    this.idleTimeout,
  });

  /// Returns an unmodifiable view of currently active child actors.
  Set<AnyActorRef> get children {
    final children = _children;
    if (children == null || children.isEmpty) {
      return const {};
    }

    return Set.unmodifiable(children);
  }

  /// Returns a point-in-time snapshot of active child actors, safe to iterate
  /// over during bottom-up cascade termination.
  List<AnyActorRef> get childrenSnapshot {
    final children = _children;
    if (children == null || children.isEmpty) {
      return const [];
    }

    return children.toList(growable: false);
  }

  /// Whether this actor was spawned at the root level (has no [parent]).
  bool get isRoot {
    return parent == null;
  }

  /// Registers [child] as an active child owned by this actor.
  void addChild(AnyActorRef child) {
    (_children ??= EffectiveSet()).add(child);
  }

  /// Cancels all active timers and runs `onExit` / `onStop` cleanup hooks.
  ///
  /// Idempotent: subsequent calls after the first have no effect.
  void dispose() {
    if (_isDisposed) {
      return;
    }

    _isDisposed = true;
    _cancelIdleTimer();
    _cancelTimers();
    _children?.clear();
    _fireStopHooks();
  }

  /// Evaluates a single incoming [envelope] against the current [behavior] and
  /// applies the resulting state transition or termination signal.
  ///
  /// Intercepts ask responses (`!letter.isRequest`) before invoking the
  /// actor's behavior. Catches any uncaught exception thrown by the behavior
  /// and converts it into a [Crashed] termination signal via [onTerminate].

  /// Evaluates a single incoming [envelope] against the current [behavior] and
  /// applies the resulting state transition or termination signal.
  ///
  /// Intercepts correlated ask responses (`!letter.isRequest`) before invoking
  /// the actor's behavior. Catches any uncaught exception thrown by the
  /// behavior and converts it into a [Crashed] termination signal via
  /// [onTerminate].
  void processMessage(
    Envelope envelope, {
    required void Function(TerminationReason reason) onTerminate,
  }) {
    final isRequest = EnvelopeAccessor.getIsRequest(envelope);
    if (!isRequest && askService.tryHandleResponse(self, envelope)) {
      return;
    }

    final message = EnvelopeAccessor.getMessage(envelope);
    final previousLetter = context.envelope;
    context.envelope = envelope;
    final current = behavior;
    EnvelopeAccessor.setContext(envelope, context);
    try {
      final next = current.invokeDynamic(message);
      if (!lifecycleService.isAlive(self)) {
        return;
      }

      switch (next.kind) {
        case BehaviorKind.stopped:
          onTerminate(const StoppedGracefully());

        case BehaviorKind.same:
        case BehaviorKind.ignored:
          break;

        case BehaviorKind.unhandled:
          logger.logWarning(
            'System',
            '${message.runtimeType} was not handled by $self in its current state.',
            tag: 'Unhandled',
          );

        case BehaviorKind.active:
          behavior = next;
      }
    } on Object catch (error, stackTrace) {
      onTerminate(Crashed(error, stackTrace));
    } finally {
      context.envelope = previousLetter;
    }
  }

  /// Unregisters [child] from this actor's active child set.
  void removeChild(AnyActorRef child) {
    _children?.remove(child);
  }

  /// Resets the inactivity watchdog timer if [idleTimeout] is configured,
  /// invoking [onTimeout] if no messages arrive before it expires.
  void resetIdleTimer(void Function(Duration timeout) onTimeout) {
    if (_isDisposed) {
      return;
    }

    final timeout = idleTimeout;
    if (timeout == null) {
      return;
    }

    _idleTimer?.cancel();
    _idleTimer = scheduler.schedule(timeout, () {
      onTimeout(timeout);
    });
  }

  /// Schedules a single-shot delayed delivery bound to this cell's lifecycle,
  /// tracking the [Timer] so it is automatically cancelled upon [dispose].
  Timer scheduleOnce(
    Envelope letter,
    Duration delay, {
    int? activatorEventId,
    required void Function(Envelope letter, int? activatorEventId) onDeliver,
  }) {
    late final Timer timer;
    var completed = false;
    timer = scheduler.schedule(delay, () {
      completed = true;
      _timers?.remove(timer);
      onDeliver(letter, activatorEventId);
    });

    if (!completed && !_isDisposed) {
      (_timers ??= EffectiveSet()).add(timer);
    }

    return timer;
  }

  void _cancelIdleTimer() {
    _idleTimer?.cancel();
    _idleTimer = null;
  }

  void _cancelTimers() {
    final timers = _timers;
    if (timers == null || timers.isEmpty) {
      return;
    }

    final snapshot = timers.toList(growable: false);
    timers.clear();
    for (var i = 0; i < snapshot.length; i++) {
      snapshot[i].cancel();
    }
  }

  void _fireStopHooks() {
    final errors = context.fireStop();
    if (errors != null) {
      for (var i = 0; i < errors.length; i++) {
        final (error, stackTrace) = errors[i];
        logger.logError(
          'System',
          'Exception in onStop of $self: $error\n$stackTrace',
          tag: 'CleanupError',
        );
      }
    }
  }
}
