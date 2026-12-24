import 'actor_ref.dart';

/// Convenience mixin for fire-and-forget (`tell`) commands inside a sealed
/// [RequestMessage] protocol that do not expect a reply.
mixin NoReplyRequest<Msg> on RequestMessage<Msg> {
  @override
  ActorRef<Object?>? get replyTo => null;

  @override
  Msg withReplyTo(ActorRef<Object?> replyTo) => this as Msg;
}

/// Contract for messages supporting transparent request-reply routing across
/// execution boundaries (local, isolate, or remote).
///
/// Implementing this interface allows routing bridges and proxies to extract
/// the original [replyTo] target and rebind it via [withReplyTo] without
/// coupling actor protocols to a specific transport layer.
abstract interface class RequestMessage<Msg> {
  /// The actor reference expecting a response, or `null` for fire-and-forget
  /// (`tell`) messages.
  ActorRef<Object?>? get replyTo;

  /// Returns a copy of this message with [replyTo] replaced by the provided
  /// bridge or proxy reference.
  Msg withReplyTo(ActorRef<Object?> replyTo);
}
