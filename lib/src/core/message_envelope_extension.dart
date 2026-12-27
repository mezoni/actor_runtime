import '../../actors.dart';

/// Convenience methods for replying to a [MessageEnvelope] inside an actor.
extension MessageEnvelopeExtension<Msg, Res> on MessageEnvelope<Msg, Res> {
  /// Sends [response] back to the caller bound to this request envelope.
  ///
  /// For external requests without a correlation ID, dispatches [response]
  /// directly to the temporary responder actor. For correlated actor-to-actor
  /// requests, binds [response] onto this envelope in place and routes it
  /// back to the caller's mailbox for interception by [ActorCell].
  ///
  /// Throws a [StateError] if the message was dispatched without a reply
  /// target (e.g., via `send` instead of `ask`) or if a response has already
  /// been set on this envelope.
  void reply(ActorContext<Msg> ctx, Res response) {
    final replyTo = MessageEnvelopeUtils.getReplyTo(this);
    final correlationId = MessageEnvelopeUtils.getCorrelationId(this);
    if (correlationId == null) {
      ctx.system.send(replyTo, response);
      return;
    }

    MessageEnvelopeUtils.setResponse(this, response);
    ctx.system.send(replyTo, this);
  }
}
