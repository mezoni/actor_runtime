import 'actor_context.dart';
import 'message_envelope.dart';

/// Convenience methods for replying to a [MessageEnvelope] inside an actor.
extension MessageEnvelopeExtension<Msg, Res> on MessageEnvelope<Msg, Res> {
  /// Sends [response] back to the caller bound to this request envelope.
  ///
  /// Throws a [StateError] if the message was dispatched without a reply
  /// target (e.g., via `send` instead of `ask`).
  void reply(ActorContext<Msg> ctx, Res response) {
    final replyTo = MessageEnvelopeUtils.getReplyTo(this);
    ctx.system.send(replyTo, response);
  }
}
