import 'package:meta/meta.dart';

import '_actor_lifecycle_service.dart';
import '_internal.dart';
import '_time.dart';
import 'actor_event.dart';
import 'actor_ref.dart';
import 'envelope.dart';
import 'scheduler.dart';

/// Internal service handling asynchronous message scheduling, delivery, and
/// causal `<T, M, A, P>` event tracing across the actor runtime.
@internal
final class EventDispatcherService {
  final Scheduler _scheduler;
  final ActorLifecycleService _lifecycleService;
  final void Function(String log)? _onLog;
  final void Function(ActorEvent event)? _onEvent;
  ActorEvent? _currentEvent;
  int _currentEventSpawnCounter = 0;
  int _eventCounter = 0;

  /// Creates an [EventDispatcherService] backed by [scheduler] and [lifecycle].
  EventDispatcherService({
    required Scheduler scheduler,
    required ActorLifecycleService lifecycle,
    void Function(String log)? onLog,
    void Function(ActorEvent event)? onEvent,
  })  : _scheduler = scheduler,
        _lifecycleService = lifecycle,
        _onLog = onLog,
        _onEvent = onEvent;

  /// The causal [ActorEvent] currently being processed, or `null` when
  /// executing outside an actor's message-handling turn.
  ActorEvent? get currentEvent {
    return _currentEvent;
  }

  /// Synchronously delivers [envelope] to [target] within the current scheduler
  /// turn, recording causal `<T, M, A, P>` metadata and resetting [target]'s
  /// idle watchdog.
  ///
  /// If [target] has already stopped, logs a dead-letter notice and drops the
  /// letter without throwing.
  void deliverNow(
    AnyActorRef target,
    Envelope envelope, {
    int? activatorEventId,
  }) {
    final effectiveMessage = EnvelopeAccessor.getMessage(envelope);
    final cell = _lifecycleService.cellOf(target);
    if (cell == null) {
      _onLog?.call(
        '[DeadLetter] ${effectiveMessage.runtimeType} for $target dropped (reason: actor stopped).',
      );

      return;
    }

    _lifecycleService.armIdleWatchdog(target, cell);
    final event = ActorEvent(
      id: ++_eventCounter,
      target: target,
      message: effectiveMessage,
      activatorId: activatorEventId,
      precursorId: cell.lastEventId,
    );

    cell.lastEventId = event.id;
    final onEvent = _onEvent;
    if (onEvent != null) {
      try {
        onEvent(event);
      } catch (e, stackTrace) {
        _onLog?.call(
          '[TracerError] Exception in onEvent observer for $target: $e\n$stackTrace',
        );
      }
    }

    final previousActiveEvent = _currentEvent;
    final previousSpawnCounter = _currentEventSpawnCounter;
    _currentEvent = event;
    _currentEventSpawnCounter = 0;
    try {
      cell.processMessage(
        envelope,
        onTerminate: (reason) {
          _lifecycleService.terminate(target, reason);
        },
      );
    } finally {
      _currentEvent = previousActiveEvent;
      _currentEventSpawnCounter = previousSpawnCounter;
    }
  }

  /// Allocates and returns the next monotonic child spawn index within the
  /// currently active causal event.
  int nextSpawnIndex() {
    return _currentEventSpawnCounter++;
  }

  /// Schedules a single delayed [envelope] delivery bound to [target]'s cell
  /// lifecycle, capturing [activatorEventId] or the active [currentEvent] ID.
  ///
  /// If [target] has already terminated, logs a dead letter and returns an
  /// immediately cancelled [Timer].
  Timer scheduleOnce(
    AnyActorRef target,
    Envelope envelope,
    Duration delay, {
    int? activatorEventId,
  }) {
    final cell = _lifecycleService.cellOf(target);
    if (cell == null) {
      final message = EnvelopeAccessor.getMessage(envelope);
      _onLog?.call(
        '[DeadLetter] Scheduled ${message.runtimeType} for $target dropped (reason: actor stopped).',
      );

      return _scheduler.schedule(Duration.zero, voidCallback)..cancel();
    }

    return cell.scheduleOnce(
      envelope,
      delay,
      activatorEventId: activatorEventId ?? _currentEvent?.id,
      onDeliver: (deliveredLetter, activatorId) {
        deliverNow(
          target,
          deliveredLetter,
          activatorEventId: activatorId,
        );
      },
    );
  }

  /// Enqueues [envelope] for asynchronous delivery to [target] via [scheduler]
  /// after [delay] (defaults to [Duration.zero]), preserving [activatorEventId]
  /// or capturing the active [currentEvent] ID.
  ///
  /// If [delay] is greater than [Duration.zero], delegates to [scheduleOnce]
  /// so the timer is bound to [target]'s lifecycle and cancelled automatically
  /// upon termination.
  void send(
    AnyActorRef target,
    Envelope envelope, {
    Duration delay = Duration.zero,
    int? activatorEventId,
  }) {
    if (delay > Duration.zero) {
      scheduleOnce(
        target,
        envelope,
        delay,
        activatorEventId: activatorEventId,
      );

      return;
    }

    if (!_lifecycleService.isAlive(target)) {
      final message = EnvelopeAccessor.getMessage(envelope);
      _onLog?.call(
        '[DeadLetter] ${message.runtimeType} for $target dropped (reason: actor stopped).',
      );

      return;
    }

    final effectiveActivator = activatorEventId ?? _currentEvent?.id;
    _scheduler.schedule(Duration.zero, () {
      deliverNow(
        target,
        envelope,
        activatorEventId: effectiveActivator,
      );
    });
  }
}
