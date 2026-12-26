import 'dart:async';

import '_ask.dart';
import 'actor_context.dart';
import 'actor_ref.dart';
import 'actor_system_extension.dart';
import 'behavior.dart';
import 'message_envelope.dart';

extension ActorContextExtension<Msg> on ActorContext<Msg> {
  /// Sends a [request] message of type [TargetMsg] to [target] and expects a
  /// reply of type [Res], invoking [onDone] upon receiving the response or
  /// [onError] if the request fails.
  ///
  /// Spawns a temporary child responder actor (`ActorRef<Res>`) owned by [self]
  /// as an intermediary to receive the reply, automatically aborting the
  /// request if [self] stops. Reports a [TimeoutException] to [onError] if
  /// [target] does not reply within [timeout], or a [StateError] if [target]
  /// terminates before replying.
  ///
  /// In real-time systems, direct message passing (`send` with an explicit
  /// `replyTo` reference) is recommended over `ask` for inter-actor
  /// communication, because `ask` incurs the overhead of spawning, watching,
  /// and stopping a temporary actor per request rather than handling replies
  /// directly within the actor's message loop.
  void ask<TargetMsg, Res>(
    ActorRef<TargetMsg> target,
    MessageEnvelope<TargetMsg, Res> request, {
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    Duration? timeout,
  }) {
    askInternal<TargetMsg, Res>(
      system,
      target,
      request,
      parent: self,
      timeout: timeout,
      onDone: onDone,
      onError: onError,
    );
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
  /// Inside a [Behavior], prefer [ask] (which maps outcomes back into [Msg]),
  /// or attach callbacks via `unawaited(ctx.askAsync(...).then(...))` without
  /// mutating actor state outside message turns.
  Future<Res> askAsync<TargetMsg, Res>(
    ActorRef<TargetMsg> target,
    MessageEnvelope<TargetMsg, Res> request, {
    Duration? timeout,
  }) {
    final completer = Completer<Res>();
    askInternal<TargetMsg, Res>(
      system,
      target,
      request,
      parent: self,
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

  /// Bridges an external [Future] into this actor's mailbox without blocking
  /// it, preserving the causal activator event ID across the async boundary.
  ///
  /// **Mapper contract:** [onSuccess] and [onError] execute outside the actor's
  /// message-processing context when [future] completes. They must be pure,
  /// non-throwing functions that only wrap the outcome into a [Msg]. Handle all
  /// business logic, state mutations, or error escalations inside the actor's
  /// [Behavior] when the resulting message arrives.
  void pipeToSelf<T>(
    Future<T> future, {
    required Msg Function(T value) onSuccess,
    required Msg Function(Object error, StackTrace stackTrace) onError,
  }) {
    system.pipeTo(future, target: self, onSuccess: onSuccess, onError: onError);
  }
}
