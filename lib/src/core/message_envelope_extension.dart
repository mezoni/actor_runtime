import 'actor_context.dart';
import 'message_envelope.dart';

extension MessageEnvelopeExtension<Msg, Res> on MessageEnvelope<Msg, Res> {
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
