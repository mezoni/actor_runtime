import 'dart:async';

import '_ask.dart';
import 'actor_ref.dart';
import 'actor_system.dart';
import 'messages.dart';

extension ActorSystemExtension on ActorSystem {
  /// Sends a request built by [messageBuilder] to [target] using a pure
  /// continuation-passing style (CPS) without allocating a [Completer] or [Future].
  ///
  /// Spawns a temporary root responder actor that monitors [target] and
  /// invokes [onSuccess] with the reply or [onError] if [target] terminates
  /// before replying ([StateError]) or fails to respond within [timeout]
  /// ([TimeoutException]).
  void ask<Msg extends RequestMessage<Msg>, Res>({
    required ActorRef<Msg> target,
    required Msg Function(ActorRef<Res> replyTo) messageBuilder,
    required void Function(Res response) onSuccess,
    required void Function(Object error, StackTrace stackTrace) onError,
    Duration? timeout,
  }) {
    askInternal<Msg, Res>(
      system: this,
      target: target,
      messageBuilder: messageBuilder,
      timeout: timeout,
      onSuccess: onSuccess,
      onError: onError,
    );
  }

  /// Sends a request built by [messageBuilder] to [target] and returns a
  /// [Future] that completes with the reply of type [Res].
  ///
  /// Spawns a temporary root responder actor to await the response without
  /// blocking the caller. Completes with a [TimeoutException] if [target] does
  /// not reply within [timeout], or a [StateError] if [target] terminates before
  /// replying.
  Future<Res> askAsync<Msg extends RequestMessage<Msg>, Res>(
    ActorRef<Msg> target,
    Msg Function(ActorRef<Res> replyTo) messageBuilder, {
    Duration? timeout,
  }) {
    final completer = Completer<Res>();
    askInternal<Msg, Res>(
      system: this,
      target: target,
      messageBuilder: messageBuilder,
      timeout: timeout,
      onSuccess: (response) {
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

  /// Sends a request built by [messageBuilder] to [target] and invokes [onDone]
  /// with the reply of type [Res].
  ///
  /// Spawns a temporary root responder actor to await the response without
  /// blocking the caller. Invokes [onError] with a [TimeoutException] if
  /// [target] does not reply within [timeout], or a [StateError] if [target]
  /// terminates before replying.
  void request<Msg extends RequestMessage<Msg>, Res>(
    ActorRef<Msg> target,
    Msg Function(ActorRef<Res> replyTo) messageBuilder, {
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    Duration? timeout,
  }) {
    askInternal<Msg, Res>(
      system: this,
      target: target,
      messageBuilder: messageBuilder,
      timeout: timeout,
      onSuccess: onDone,
      onError: onError,
    );
  }
}
