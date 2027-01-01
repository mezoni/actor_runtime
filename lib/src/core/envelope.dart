import 'actor_context.dart';
import 'actor_ref.dart';
import 'ask.dart';

/// Mutable transport envelope routed through actor mailboxes.
final class Envelope {
  Object? _payload;
  AnyActorRef? _sender;
  int? _correlationId;
  AskReply? _reply;
  bool _isRequest;
  ActorContext<Object?>? _context;

  Envelope({
    required Object? payload,
    AnyActorRef? sender,
    int? correlationId,
  })  : _payload = payload,
        _sender = sender,
        _correlationId = correlationId,
        _isRequest = true;

  Envelope._({
    required Object? payload,
    required AnyActorRef? sender,
    required int? correlationId,
    required AskReply? reply,
    required bool isRequest,
  })  : _payload = payload,
        _sender = sender,
        _correlationId = correlationId,
        _reply = reply,
        _isRequest = isRequest;

  @override
  String toString() {
    final activeMessage = _isRequest ? _payload : _reply;
    return 'Envelope(isRequest: $_isRequest, message: $activeMessage, sender: $_sender, correlationId: $_correlationId)';
  }
}

/// Internal accessor providing full read/write access to [Envelope] internals
/// within the runtime without exposing mutable state in the public API.
abstract final class EnvelopeAccessor {
  static void completeFailure(
    Envelope envelope,
    Object error,
    StackTrace stackTrace,
  ) {
    envelope._isRequest = false;
    envelope._payload = null;
    envelope._reply = AskReplyFailure(error, stackTrace);
  }

  static void completeSuccess(Envelope envelope, Object? value) {
    envelope._isRequest = false;
    envelope._payload = null;
    envelope._reply = AskReplySuccess(value);
  }

  /// Creates a transport-safe shallow copy of [envelope] without the bound
  /// [ActorContext], suitable for crossing `Isolate` boundaries.
  static Envelope copyWithoutContext(Envelope envelope) {
    return Envelope._(
      payload: envelope._payload,
      sender: envelope._sender,
      correlationId: envelope._correlationId,
      reply: envelope._reply,
      isRequest: envelope._isRequest,
    );
  }

  static ActorContext<Object?>? getContext(Envelope envelope) {
    return envelope._context;
  }

  static int? getCorrelationId(Envelope envelope) {
    return envelope._correlationId;
  }

  static bool getIsRequest(Envelope envelope) {
    return envelope._isRequest;
  }

  static Object? getMessage(Envelope envelope) {
    return envelope._isRequest ? envelope._payload : envelope._reply;
  }

  static Object? getPayload(Envelope envelope) {
    return envelope._payload;
  }

  static AskReply? getReply(Envelope envelope) {
    return envelope._reply;
  }

  static AnyActorRef? getSender(Envelope envelope) {
    return envelope._sender;
  }

  static bool isRequest(Envelope envelope) {
    return envelope._isRequest;
  }

  static void setContext(Envelope envelope, ActorContext<Object?>? context) {
    envelope._context = context;
  }

  static void setCorrelationId(Envelope envelope, int? correlationId) {
    envelope._correlationId = correlationId;
  }

  static void setIsRequest(Envelope envelope, bool isRequest) {
    envelope._isRequest = isRequest;
  }

  static void setPayload(Envelope envelope, Object? payload) {
    envelope._payload = payload;
  }

  static void setReply(Envelope envelope, AskReply? reply) {
    envelope._reply = reply;
  }

  static void setResponse(Envelope envelope, AskReply reply) {
    envelope._isRequest = false;
    envelope._payload = null;
    envelope._reply = reply;
    envelope._context = null;
  }

  static void setSender(Envelope envelope, AnyActorRef? sender) {
    envelope._sender = sender;
  }
}
