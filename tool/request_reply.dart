import 'package:actor_runtime/actors.dart';

mixin RequestReply<Msg, Res> {
  AnyActorRef? _replyTo;
}

final class RequestReplyUtils {
  RequestReplyUtils._();

  AnyActorRef getReplyTo(RequestReply<Object, Object?> msg) {
    final replyTo = msg._replyTo;
    if (replyTo == null) {
      throw StateError('Error');
    }

    return replyTo;
  }

  void setReplyTo(RequestReply<Object, Object?> msg, AnyActorRef replyTo) {
    msg._replyTo = replyTo;
  }
}
