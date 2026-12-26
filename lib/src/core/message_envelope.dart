import 'actor_ref.dart';

/// Base contract for message hierarchies where messages are dispatched via
/// `ask` or sent across isolate boundaries (e.g., `spawnInIsolate`).
///
/// Regular local messages sent via `send` do not need to implement this
/// interface. When used on a `sealed` or `abstract` root message class,
/// mix in [MessageEnvelope] on every concrete message subclass instead of
/// implementing [getMessageEnvelope] manually.
abstract interface class IMessageEnvelope {
  /// Returns the underlying [MessageEnvelope] carrying the routing state.
  ///
  /// Do not override or implement manually; mix in [MessageEnvelope] instead.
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
  MessagingContract _contract = MessagingContract.unbound;

  @override
  MessageEnvelope<Object?, Object?> getMessageEnvelope() => this;
}

/// Low-level helpers for inspecting and binding [MessageEnvelope] state.
///
/// Intended for runtime internals and transport/bridge extensions (such as
/// remote nodes or isolate proxies). Application code should use `ask`,
/// `send`, and [MessageEnvelopeExtension.reply] instead.
final class MessageEnvelopeUtils {
  MessageEnvelopeUtils._();

  /// Binds an [MessagingContract.unbound] envelope [msg] to [MessagingContract.noReply].
  ///
  /// Throws a [StateError] if [msg] is not [MessagingContract.unbound].
  static void bindNoReply(IMessageEnvelope msg) {
    final env = msg.getMessageEnvelope();
    if (env._contract != MessagingContract.unbound) {
      throw StateError(
        'Expected an unbound MessageEnvelope for ${msg.runtimeType}, but got ${env._contract.name}.',
      );
    }
    env._contract = MessagingContract.noReply;
  }

  /// Binds an [MessagingContract.unbound] envelope [msg] to [MessagingContract.withReply]
  /// targeting [replyTo].
  ///
  /// Throws a [StateError] if [msg] is not [MessagingContract.unbound].
  static void bindWithReply(IMessageEnvelope msg, AnyActorRef replyTo) {
    final env = msg.getMessageEnvelope();
    if (env._contract != MessagingContract.unbound) {
      throw StateError(
        'Expected an unbound MessageEnvelope for ${msg.runtimeType}, but got ${env._contract.name}.',
      );
    }
    env._contract = MessagingContract.withReply;
    env._replyTo = replyTo;
  }

  /// Returns the current [MessagingContract] bound to [msg].
  static MessagingContract getContract(IMessageEnvelope msg) =>
      msg.getMessageEnvelope()._contract;

  /// Returns the reply target [ActorRef] bound to [msg].
  ///
  /// Throws a [StateError] if [msg] was not bound with [MessagingContract.withReply].
  static AnyActorRef getReplyTo(IMessageEnvelope msg) {
    final env = msg.getMessageEnvelope();
    final replyTo = env._replyTo;
    if (replyTo == null) {
      throw StateError(
        'Expected a replyTo reference for ${msg.runtimeType}, but contract is ${env._contract.name}.',
      );
    }
    return replyTo;
  }

  /// Rebinds the reply target of [msg] to [replyTo] across a transport or
  /// isolate boundary.
  ///
  /// Throws a [StateError] if [msg] does not have [MessagingContract.withReply].
  static void rebindReplyTo(IMessageEnvelope msg, AnyActorRef replyTo) {
    final env = msg.getMessageEnvelope();
    if (env._contract != MessagingContract.withReply) {
      throw StateError(
        'Expected a withReply MessageEnvelope for ${msg.runtimeType}, but got ${env._contract.name}.',
      );
    }
    env._replyTo = replyTo;
  }

  /// Rebinds the reply target of [msg] to [replyTo] across a transport or
  /// isolate boundary.
  ///
  /// Throws a [StateError] if [msg] does not have [MessagingContract.withReply].
  static void setReplyTo(IMessageEnvelope msg, AnyActorRef replyTo) {
    final env = msg.getMessageEnvelope();
    if (env._contract != MessagingContract.withReply) {
      throw StateError(
        'Expected a withReply MessageEnvelope for ${msg.runtimeType}, but got ${env._contract.name}.',
      );
    }
    env._replyTo = replyTo;
  }
}

/// Describes the delivery and reply contract bound to a [MessageEnvelope].
enum MessagingContract {
  /// The message was dispatched as a fire-and-forget command; no reply is expected.
  noReply,

  /// The message has been instantiated but not yet dispatched via `ask` or `send`.
  unbound,

  /// The message was dispatched as a request expecting a reply to a bound [ActorRef].
  withReply,
}
