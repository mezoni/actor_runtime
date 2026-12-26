import 'dart:async';

import '_ask.dart';
import 'actor_ref.dart';
import 'actor_system.dart';
import 'message_envelope.dart';

extension ActorSystemExtension on ActorSystem {
  /// Sends a [request] message of type [Msg] to [target] and expects a reply
  /// of type [Res], invoking [onDone] upon receiving the response or [onError]
  /// if the request fails.
  ///
  /// Spawns a temporary root responder actor (`ActorRef<Res>`) as an
  /// intermediary to receive the reply without blocking the caller. Reports a
  /// [TimeoutException] to [onError] if [target] does not reply within
  /// [timeout], or a [StateError] if [target] terminates before replying.
  ///
  /// In real-time systems, direct message passing (`send` with an explicit
  /// `replyTo` reference) is recommended over `ask` for inter-actor
  /// communication, because `ask` incurs the overhead of spawning, watching,
  /// and stopping a temporary actor per request rather than handling replies
  /// directly within the actor's message loop.
  void ask<Msg, Res>(
    ActorRef<Msg> target,
    MessageEnvelope<Msg, Res> request, {
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    Duration? timeout,
  }) {
    askInternal<Msg, Res>(
      this,
      target,
      request,
      timeout: timeout,
      onDone: onDone,
      onError: onError,
    );
  }

  /// Sends [request] to [target] and returns a [Future] that completes with the
  /// reply of type [Res].
  ///
  /// Spawns a temporary root responder actor to await the response without
  /// blocking the caller. Completes with a [TimeoutException] if [target] does
  /// not reply within [timeout], or a [StateError] if [target] terminates before
  /// replying.
  ///
  /// **Actor concurrency warning:** Do not `await` the returned [Future]
  /// directly inside an actor's [Behavior] handler, as suspending across turns
  /// breaks single-threaded state isolation and can cause race conditions.
  /// Inside a [Behavior], prefer `ctx.ask(...)` (which maps outcomes back into
  /// the actor's mailbox), or attach callbacks via
  /// `unawaited(system.askAsync(...).then(...))` without mutating actor state
  /// outside message turns.
  Future<Res> askAsync<Msg, Res>(
    ActorRef<Msg> target,
    MessageEnvelope<Msg, Res> request, {
    Duration? timeout,
  }) {
    final completer = Completer<Res>();
    askInternal<Msg, Res>(
      this,
      target,
      request,
      timeout: timeout,
      onDone: (response) {
        if (!completer.isCompleted) {
          completer.complete(response);
        }
      },
      onError: (error, stackTrace) {
        if (!completer.isCompleted) {
          completer.completeError(error, stackTrace);
        }
      },
    );

    return completer.future;
  }

  /// Subscribes to an external [Stream] and forwards its events into [target]'s
  /// mailbox, preserving the causal activator event ID across async boundaries.
  ///
  /// **Mapper contract:** [onData], [onError], and [onDone] execute outside the
  /// actor's message-processing context. They must be pure, non-throwing
  /// functions that only wrap stream events into a [Msg].
  StreamSubscription<Res> pipeStreamTo<Res, Msg>(
    Stream<Res> stream, {
    required ActorRef<Msg> target,
    required Msg Function(Res value) onData,
    required Msg Function(Object error, StackTrace stackTrace) onError,
    Msg Function()? onDone,
  }) {
    final capturedActivatorId = currentEvent?.id;
    return stream.listen(
      (value) {
        try {
          send(target, onData(value), activatorEventId: capturedActivatorId);
        } catch (e) {
          log('[PipeStreamError] Exception in onData mapper for $target: $e');
        }
      },
      onError: (Object err, StackTrace st) {
        try {
          send(target, onError(err, st), activatorEventId: capturedActivatorId);
        } catch (e) {
          log('[PipeStreamError] Exception in onError mapper for $target: $e');
        }
      },
      onDone: onDone == null
          ? null
          : () {
              try {
                send(target, onDone(), activatorEventId: capturedActivatorId);
              } catch (e) {
                log('[PipeStreamError] Exception in onDone mapper for $target: $e');
              }
            },
    );
  }

  /// Bridges an external [Future] into this actor's mailbox without blocking
  /// it, preserving the causal activator event ID across the async boundary.
  ///
  /// **Mapper contract:** [onSuccess] and [onError] execute outside the actor's
  /// message-processing context when [future] completes. They must be pure,
  /// non-throwing functions that only wrap the outcome into a [Msg]. Handle all
  /// business logic, state mutations, or error escalations inside the actor's
  /// [Behavior] when the resulting message arrives.
  void pipeTo<Res, Msg>(
    Future<Res> future, {
    required ActorRef<Msg> target,
    required Msg Function(Res value) onSuccess,
    required Msg Function(Object error, StackTrace stackTrace) onError,
  }) {
    final capturedActivatorId = currentEvent?.id;
    unawaited(future.then(
      (value) {
        try {
          send(target, onSuccess(value), activatorEventId: capturedActivatorId);
        } catch (e) {
          log('[PipeError] Exception in onSuccess mapper for $target: $e');
        }
      },
      onError: (Object err, StackTrace st) {
        try {
          send(target, onError(err, st), activatorEventId: capturedActivatorId);
        } catch (e) {
          log('[PipeError] Exception in onError mapper for $target: $e');
        }
      },
    ));
  }
}
