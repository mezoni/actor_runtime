import 'ask.dart';
import 'envelope.dart';

extension LetterExtension on Envelope {
  /// Sends a successful [response] back to the caller bound to this envelope.
  ///
  /// Binds an [AskReplySuccess] payload onto this envelope in place and routes it
  /// back to the caller's mailbox (either the temporary responder actor for
  /// external `ask` calls or the requesting actor's `ActorCell` for
  /// `ActorContext.ask`).
  ///
  /// Throws a [StateError] if the message was dispatched without a reply
  /// target (e.g., via `send` instead of `ask`) or if a response has already
  /// been set on this envelope.
  void reply<Msg, Res, R extends Res>(
    Ask<Msg, Res> msg,
    R response,
  ) {
    if (!EnvelopeAccessor.isRequest(this)) {
      throw StateError('Envelope has already been replied to.');
    }

    EnvelopeAccessor.completeSuccess(this, response);
    _dispatchReply(AskReplySuccess(response));
  }

  /// Sends a failure [error] (and optional [stackTrace]) back to the caller
  /// bound to this envelope.
  ///
  /// Binds an [AskReplyFailure] payload onto this envelope in place and routes it
  /// back to the caller, completing `onError` (or failing `askAsync`) without
  /// crashing the responding actor.
  ///
  /// Throws a [StateError] if the message was dispatched without a reply
  /// target or if a response has already been set on this envelope.
  void replyError<Msg>(
    Ask<Msg, Object?> msg,
    Object error, [
    StackTrace? stackTrace,
  ]) {
    if (!EnvelopeAccessor.isRequest(this)) {
      throw StateError('Envelope has already been replied to.');
    }

    EnvelopeAccessor.completeFailure(
      this,
      error,
      stackTrace ?? StackTrace.empty,
    );

    _dispatchReply(AskReplyFailure(error, stackTrace ?? StackTrace.current));
  }

  /// Transitions this envelope into a response carrying [reply], unbinds
  /// its execution context, and routes it back to the originating sender.
  ///
  /// Throws a [StateError] if this envelope has already been replied to,
  /// has no return address ([sender]), or was not bound to an active
  /// [ActorContext] upon delivery.
  void _dispatchReply(AskReply reply) {
    final sender = EnvelopeAccessor.getSender(this);
    if (sender == null) {
      final payload = EnvelopeAccessor.getPayload(this);
      throw StateError(
        'Cannot reply to $payload: envelope has no sender (message was not sent via ask).',
      );
    }

    final context = EnvelopeAccessor.getContext(this);
    if (context == null) {
      final payload = EnvelopeAccessor.getPayload(this);
      throw StateError(
        'Cannot reply to $payload: envelope is not bound to an active ActorContext.',
      );
    }

    EnvelopeAccessor.setIsRequest(this, false);
    EnvelopeAccessor.setPayload(this, null);
    EnvelopeAccessor.setReply(this, reply);
    EnvelopeAccessor.setContext(this, null);
    context.system.sendEnvelope(sender, this);
  }
}
