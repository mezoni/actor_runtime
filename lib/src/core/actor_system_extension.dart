import 'dart:async';

import 'actor_ref.dart';
import 'actor_system.dart';
import 'ask.dart';

extension ActorSystemExtension on ActorSystem {
  /// Sends [message] to [target] and returns a [Future] that completes with the
  /// reply of type [Res].
  ///
  /// Spawns a temporary root responder actor to await the response without
  /// blocking the caller. Completes with a [TimeoutException] if [target] does
  /// not reply within [timeout], or a [StateError] if [target] terminates before
  /// replying.
  ///
  /// **Actor concurrency warning:** Do not `await` the returned [Future]
  /// directly inside an actor's `Behavior` handler, as suspending across turns
  /// breaks single-threaded state isolation and can cause race conditions.
  /// Inside a `Behavior`, prefer `ctx.ask(...)` (which maps results back into
  /// the actor's mailbox), or attach callbacks via
  /// `unawaited(system.askAsync(...).then(...))` without mutating actor state
  /// outside message turns.
  Future<Res> askAsync<Msg, Res>(
    ActorRef<Msg> target,
    Ask<Msg, Res> message, {
    required Duration timeout,
  }) {
    final completer = Completer<Res>();
    ask<Msg, Res>(
      target,
      message,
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
  /// Automatically cancels the underlying [StreamSubscription] if [target]
  /// terminates before the stream completes.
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
    bool cancelOnError = false,
  }) {
    // TODO(streams): Add a separate `pipeStreamWithBackpressure` (or ActorSink)
    // using subscription pause/resume driven by `ask` acknowledgements for
    // high-throughput producers.
    final capturedActivatorId = currentEvent?.id;
    late final StreamSubscription<Res> subscription;
    void Function()? unwatch;

    void cleanup() {
      unwatch?.call();
      unwatch = null;
    }

    subscription = stream.listen(
      (value) {
        try {
          send(target, onData(value), activatorEventId: capturedActivatorId);
        } catch (e, s) {
          logger.logError(
            'System',
            'Exception in onData mapper for $target: $e',
            tag: 'PipeStreamError',
            error: e,
            stackTrace: s,
          );
        }
      },
      onError: (Object err, StackTrace st) {
        if (cancelOnError) {
          cleanup();
        }
        try {
          send(target, onError(err, st), activatorEventId: capturedActivatorId);
        } catch (e, s) {
          logger.logError(
            'System',
            'Exception in onError mapper for $target: $e',
            tag: 'PipeStreamError',
            error: e,
            stackTrace: s,
          );
        }
      },
      onDone: () {
        cleanup();
        if (onDone == null) {
          return;
        }
        try {
          send(target, onDone(), activatorEventId: capturedActivatorId);
        } catch (e, s) {
          logger.logError(
            'System',
            'Exception in onDone mapper for $target: $e',
            tag: 'PipeStreamError',
            error: e,
            stackTrace: s,
          );
        }
      },
      cancelOnError: cancelOnError,
    );

    unwatch = onTerminated(target, (_, __) {
      unwatch = null;
      unawaited(subscription.cancel());
    });

    return subscription;
  }

  /// Bridges an external [Future] into this actor's mailbox without blocking
  /// it, preserving the causal activator event ID across the async boundary.
  ///
  /// **Mapper contract:** [onDone] and [onError] execute outside the actor's
  /// message-processing context when [future] completes. They must be pure,
  /// non-throwing functions that only wrap the result into a [Msg]. Handle all
  /// business logic, state mutations, or error escalations inside the actor's
  /// [Behavior] when the resulting message arrives.
  void pipeTo<Res, Msg>(
    Future<Res> future, {
    required ActorRef<Msg> target,
    required Msg Function(Res value) onDone,
    required Msg Function(Object error, StackTrace stackTrace) onError,
  }) {
    final capturedActivatorId = currentEvent?.id;
    unawaited(future.then(
      (value) {
        try {
          send(target, onDone(value), activatorEventId: capturedActivatorId);
        } catch (e, s) {
          logger.logError(
            'System',
            'Exception in onDone mapper for $target: $e',
            tag: 'PipeError',
            error: e,
            stackTrace: s,
          );
        }
      },
      onError: (Object err, StackTrace st) {
        try {
          send(target, onError(err, st), activatorEventId: capturedActivatorId);
        } catch (e, s) {
          logger.logError(
            'System',
            'Exception in onError mapper for $target: $e',
            tag: 'PipeError',
            error: e,
            stackTrace: s,
          );
        }
      },
    ));
  }
}
