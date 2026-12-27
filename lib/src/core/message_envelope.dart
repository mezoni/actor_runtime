import 'actor_ref.dart';

typedef AnyMessageEnvelope = MessageEnvelope<Object?, Object?>;

/// Base contract for message hierarchies where messages are dispatched via
/// `ask` or sent across isolate boundaries (e.g., `spawnInIsolate`).
///
/// Regular local messages sent via `send` do not need to implement this
/// interface. When used on a `sealed` or `abstract` root message class,
/// mix in [MessageEnvelope] on every concrete message subclass instead of
/// implementing [getMessageEnvelope] manually.
abstract interface class IMessageEnvelope {
  MessageEnvelope<Object?, Object?> getMessageEnvelope();
}

/// Attaches request-reply routing metadata to a message of type [Msg]
/// expecting a response of type [Res].
///
/// Required for messages used with `ask` / `askAsync` and for messages
/// delivered to actors spawned in separate isolates (`spawnInIsolate`).
/// Plain fire-and-forget messages sent locally via `send` do not need this
/// mixin.
///
/// Once dispatched via `ask` or `send`, the envelope becomes bound to a
/// [MessagingContract] and cannot be reused for another request.
mixin MessageEnvelope<Msg, Res> implements IMessageEnvelope {
  AnyActorRef? _replyTo;
  int? _correlationId;
  Object? _response;
  bool _hasResponse = false;
  MessagingContract _contract = MessagingContract.unbound;

  @override
  MessageEnvelope<Object?, Object?> getMessageEnvelope() {
    return this;
  }
}

/// Runtime internal API; member-level documentation is intentionally omitted.
final class MessageEnvelopeUtils {
  MessageEnvelopeUtils._();

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static void assertUnbound(AnyMessageEnvelope envelope) {
    if (envelope._contract != MessagingContract.unbound) {
      throw StateError(
        'Expected an unbound MessageEnvelope for ${envelope.runtimeType}, but got ${envelope._contract.name}.',
      );
    }
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static void bindNoReply(AnyMessageEnvelope envelope) {
    assertUnbound(envelope);
    envelope._contract = MessagingContract.noReply;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static void bindWithReply(
    AnyMessageEnvelope envelope,
    AnyActorRef replyTo, {
    int? correlationId,
  }) {
    assertUnbound(envelope);
    envelope._contract = MessagingContract.withReply;
    envelope._replyTo = replyTo;
    envelope._correlationId = correlationId;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static MessagingContract getContract(AnyMessageEnvelope envelope) {
    return envelope._contract;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static int? getCorrelationId(AnyMessageEnvelope envelope) {
    return envelope._correlationId;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static AnyActorRef getReplyTo(AnyMessageEnvelope envelope) {
    final replyTo = envelope._replyTo;
    if (replyTo == null) {
      throw StateError(
        'Expected a replyTo reference for ${envelope.runtimeType}, but contract is ${envelope._contract.name}.',
      );
    }

    return replyTo;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static Object? getResponse(AnyMessageEnvelope envelope) {
    if (!envelope._hasResponse) {
      throw StateError(
        'No response bound on MessageEnvelope for ${envelope.runtimeType}.',
      );
    }

    return envelope._response;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static bool hasResponse(AnyMessageEnvelope envelope) {
    return envelope._hasResponse;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static void rebindReplyTo(AnyMessageEnvelope envelope, AnyActorRef replyTo) {
    _assertWithReply(envelope);
    envelope._replyTo = replyTo;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static void setReplyTo(AnyMessageEnvelope envelope, AnyActorRef replyTo) {
    _assertWithReply(envelope);
    envelope._replyTo = replyTo;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static void setResponse(AnyMessageEnvelope envelope, Object? response) {
    _assertWithReply(envelope);
    if (envelope._hasResponse) {
      throw StateError(
        'Response already set on MessageEnvelope for ${envelope.runtimeType}.',
      );
    }

    envelope._response = response;
    envelope._hasResponse = true;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  static void _assertWithReply(AnyMessageEnvelope envelope) {
    if (envelope._contract != MessagingContract.withReply) {
      throw StateError(
        'Expected a withReply MessageEnvelope for ${envelope.runtimeType}, but got ${envelope._contract.name}.',
      );
    }
  }
}

/// Runtime internal API; member-level documentation is intentionally omitted.
enum MessagingContract {
  noReply,
  unbound,
  withReply,
}
