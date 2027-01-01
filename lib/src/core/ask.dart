/// Pure marker interface binding the request type [Msg] and response type [Res].
abstract interface class Ask<Msg, Res> {}

/// Represents the result of a request dispatched via `ask` or `askAsync`.
sealed class AskReply {
  AskReply();
}

/// Carries an [error] and [stackTrace] reported by the target actor via
/// `replyError`.
final class AskReplyFailure extends AskReply {
  /// The failure object or exception reported by the target actor.
  final Object error;

  /// The stack trace captured when the failure occurred or was reported.
  final StackTrace stackTrace;

  /// Creates a failed ask reply carrying [error] and [stackTrace].
  AskReplyFailure(this.error, this.stackTrace);
}

/// Carries a successful [value] returned by the target actor.
final class AskReplySuccess extends AskReply {
  /// The response payload produced by the target actor.
  final Object? value;

  /// Creates a successful ask reply carrying [value].
  AskReplySuccess(this.value);
}
