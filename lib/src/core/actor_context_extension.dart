import 'dart:async';

import 'actor_context.dart';
import 'actor_ref.dart';
import 'actor_system_extension.dart';
import 'ask.dart';
import 'behavior.dart';
import 'logger.dart';

extension ActorContextExtension<Msg> on ActorContext<Msg> {
  /// Synchronous logger emitting system diagnostic and lifecycle events.
  ///
  /// Subscribe via [Logger.listen] to observe emitted [LogRecord] entries.
  Logger get logger {
    return system.logger;
  }

  /// Sends [request] to [target] and returns a [Future] that completes with the
  /// reply of type [Res].
  ///
  /// Spawns a temporary child actor owned by [self] to await the response, so
  /// the ask is automatically aborted if [self] terminates. Completes with a
  /// [TimeoutException] if [target] does not reply within [timeout], or a
  /// [StateError] if [target] terminates before replying or if [self] stops.
  ///
  /// **Actor concurrency warning:** Do not `await` the returned [Future]
  /// directly inside an actor's [Behavior] handler, as suspending across turns
  /// breaks single-threaded state isolation and can cause race conditions.
  /// Inside a [Behavior], prefer [ask] (which maps results back into [Msg]),
  /// or attach callbacks via `unawaited(ctx.askAsync(...).then(...))` without
  /// mutating actor state outside message turns.
  Future<Res> askAsync<TargetMsg, Res>(
    ActorRef<TargetMsg> target,
    Ask<TargetMsg, Res> request, {
    required Duration timeout,
  }) {
    final completer = Completer<Res>();
    ask<TargetMsg, Res>(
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

  /// Creates a permanent child adapter actor that translates incoming messages
  /// of type [ExternalMsg] into [Msg] and forwards them to [self].
  ///
  /// The adapter shares the lifecycle of [self] and terminates automatically
  /// when [self] stops. Use this when subscribing to external actors or event
  /// buses whose message types differ from [Msg].
  ActorRef<ExternalMsg> messageAdapter<ExternalMsg>(
    Msg Function(ExternalMsg externalMessage) mapper, {
    String? name,
  }) {
    return spawn<ExternalMsg>(
      name ?? 'Adapter_${ExternalMsg.toString()}',
      (adapterCtx) {
        return Behavior((externalMessage) {
          send(self, mapper(externalMessage));
          return Behavior.same();
        });
      },
    );
  }

  /// Subscribes to an external [Stream] and forwards its events into this
  /// actor's mailbox without blocking it, preserving the causal activator event
  /// ID across async boundaries.
  ///
  /// Automatically cancels the underlying [StreamSubscription] if this actor
  /// terminates before the stream completes.
  ///
  /// **Mapper contract:** [onData], [onError], and [onDone] execute outside the
  /// actor's message-processing context. They must be pure, non-throwing
  /// functions that only wrap stream events into a [Msg]. Handle all business
  /// logic, state mutations, or error escalations inside the actor's
  /// [Behavior] when the resulting messages arrive.
  StreamSubscription<T> pipeStreamToSelf<T>(
    Stream<T> stream, {
    required Msg Function(T value) onData,
    required Msg Function(Object error, StackTrace stackTrace) onError,
    Msg Function()? onDone,
    bool cancelOnError = false,
  }) {
    return system.pipeStreamTo(
      stream,
      target: self,
      onData: onData,
      onError: onError,
      onDone: onDone,
      cancelOnError: cancelOnError,
    );
  }

  /// Bridges an external [Future] into this actor's mailbox without blocking
  /// it, preserving the causal activator event ID across the async boundary.
  ///
  /// **Mapper contract:** [onDone] and [onError] execute outside the actor's
  /// message-processing context when [future] completes. They must be pure,
  /// non-throwing functions that only wrap the result into a [Msg]. Handle all
  /// business logic, state mutations, or error escalations inside the actor's
  /// [Behavior] when the resulting message arrives.
  void pipeToSelf<T>(
    Future<T> future, {
    required Msg Function(T value) onDone,
    required Msg Function(Object error, StackTrace stackTrace) onError,
  }) {
    system.pipeTo(future, target: self, onDone: onDone, onError: onError);
  }
}
