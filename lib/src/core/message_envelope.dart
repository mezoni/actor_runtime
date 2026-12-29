import 'package:meta/meta.dart';

import 'actor_ref.dart';

typedef AnyMessageEnvelope = MessageEnvelope<Object?, Object?>;

/// Carries an [error] and [stackTrace] reported by the target actor via
/// `replyError`.
final class AskFailure extends AskReply {
  final Object error;
  final StackTrace stackTrace;

  const AskFailure(this.error, this.stackTrace);
}

/// Represents the outcome of a request dispatched via `ask` or `askAsync`.
sealed class AskReply {
  const AskReply();
}

/// Carries a successful [value] returned by the target actor.
final class AskSuccess extends AskReply {
  final Object? value;

  const AskSuccess(this.value);
}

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
  int? _hostCorrelationId;
  AskReply? _response;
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
  @internal
  static void assertUnbound(AnyMessageEnvelope envelope) {
    if (envelope._contract != MessagingContract.unbound) {
      throw StateError(
        'Expected an unbound MessageEnvelope for ${envelope.runtimeType}, but got ${envelope._contract.name}.',
      );
    }
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  @internal
  static void bindNoReply(AnyMessageEnvelope envelope) {
    assertUnbound(envelope);
    envelope._contract = MessagingContract.noReply;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  @internal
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
  @internal
  static MessagingContract getContract(AnyMessageEnvelope envelope) {
    return envelope._contract;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  @internal
  static int? getCorrelationId(AnyMessageEnvelope envelope) {
    return envelope._correlationId;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  @internal
  static int? getHostCorrelationId(AnyMessageEnvelope envelope) {
    return envelope._hostCorrelationId;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  @internal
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
  @internal
  static AskReply getResponse(AnyMessageEnvelope envelope) {
    final response = envelope._response;
    if (response == null) {
      throw StateError(
        'No response bound on MessageEnvelope for ${envelope.runtimeType}.',
      );
    }

    return response;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  @internal
  static bool hasResponse(AnyMessageEnvelope envelope) {
    return envelope._response != null;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  @internal
  static void rebindReplyTo(AnyMessageEnvelope envelope, AnyActorRef replyTo) {
    _assertWithReply(envelope);
    envelope._replyTo = replyTo;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  @internal
  static void setCorrelationId(
    AnyMessageEnvelope envelope,
    int? correlationId,
  ) {
    _assertWithReply(envelope);
    envelope._correlationId = correlationId;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  @internal
  static void setHostCorrelationId(
    AnyMessageEnvelope envelope,
    int? correlationId,
  ) {
    _assertWithReply(envelope);
    envelope._hostCorrelationId = correlationId;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  @internal
  static void setReplyTo(AnyMessageEnvelope envelope, AnyActorRef replyTo) {
    _assertWithReply(envelope);
    envelope._replyTo = replyTo;
  }

  /// Runtime internal API; member-level documentation is intentionally omitted.
  @internal
  static void setResponse(AnyMessageEnvelope envelope, AskReply response) {
    _assertWithReply(envelope);
    if (envelope._response != null) {
      throw StateError(
        'Response already set on MessageEnvelope for ${envelope.runtimeType}.',
      );
    }

    envelope._response = response;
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
