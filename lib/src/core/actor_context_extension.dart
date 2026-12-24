import 'dart:async';

import '_ask.dart';
import 'actor_context.dart';
import 'actor_ref.dart';
import 'actor_system_extension.dart';
import 'behavior.dart';
import 'messages.dart';

extension ActorContextExtension<Msg> on ActorContext<Msg> {
  /// Sends a request built by [messageBuilder] to [target] and adapts the
  /// eventual response or failure into a [Msg] delivered back to [self].
  ///
  /// Spawns a temporary child actor owned by [self] to await the reply, so the
  /// ask is automatically aborted if [self] terminates. Fails with a
  /// [TimeoutException] if [target] does not reply within [timeout], or a
  /// [StateError] if [target] terminates before replying.
  ///
  /// **Mapper contract:** [onSuccess] and [onError] execute inside the temporary
  /// responder's turn when the outcome arrives. Keep them pure, side-effect-free
  /// transformations into [Msg]; perform all state updates and error handling
  /// inside this actor's [Behavior] upon receiving the mapped message.
  void ask<TargetMsg extends RequestMessage<TargetMsg>, Res>({
    required ActorRef<TargetMsg> target,
    required TargetMsg Function(ActorRef<Res> replyTo) messageBuilder,
    required Msg Function(Res response) onSuccess,
    required Msg Function(Object error, StackTrace stackTrace) onError,
    Duration? timeout,
  }) {
    askInternal<TargetMsg, Res>(
      system: system,
      target: target,
      messageBuilder: messageBuilder,
      parent: self,
      timeout: timeout,
      onSuccess: (res) => send(self, onSuccess(res)),
      onError: (err, st) => send(self, onError(err, st)),
    );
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
