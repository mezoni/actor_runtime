import 'actor_context.dart';
import 'message_envelope.dart';

/// Convenience methods for replying to a [MessageEnvelope] inside an actor.
extension MessageEnvelopeExtension<Msg, Res> on MessageEnvelope<Msg, Res> {
  /// Sends a successful [response] back to the caller bound to this envelope.
  ///
  /// Binds an [AskSuccess] payload onto this envelope in place and routes it
  /// back to the caller's mailbox (either the temporary responder actor for
  /// external `ask` calls or the requesting actor's `ActorCell` for
  /// `ActorContext.ask`).
  ///
  /// Throws a [StateError] if the message was dispatched without a reply
  /// target (e.g., via `send` instead of `ask`) or if a response has already
  /// been set on this envelope.
  void reply(ActorContext<Msg> ctx, Res response) {
    _dispatchReply(ctx, AskSuccess(response));
  }

  /// Sends a failure [error] (and optional [stackTrace]) back to the caller
  /// bound to this envelope.
  ///
  /// Binds an [AskFailure] payload onto this envelope in place and routes it
  /// back to the caller, completing `onError` (or failing `askAsync`) without
  /// crashing the responding actor.
  ///
  /// Throws a [StateError] if the message was dispatched without a reply
  /// target or if a response has already been set on this envelope.
  void replyError(
    ActorContext<Msg> ctx,
    Object error, [
    StackTrace? stackTrace,
  ]) {
    _dispatchReply(ctx, AskFailure(error, stackTrace ?? StackTrace.current));
  }

  void _dispatchReply(ActorContext<Msg> ctx, AskReply reply) {
    final replyTo = MessageEnvelopeUtils.getReplyTo(this);
    MessageEnvelopeUtils.setResponse(this, reply);
    ctx.system.send(replyTo, this);
  }
}
