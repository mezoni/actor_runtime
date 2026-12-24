import '_time.dart';
import 'actor_context.dart';
import 'actor_ref.dart';
import 'actor_system.dart';
import 'behavior.dart';
import 'messages.dart';
import 'termination.dart';

/// Core implementation of the request-response (`ask`) pattern.
///
/// Spawns a short-lived responder actor (either as a child of [parent] or at
/// the root level of [system]) with an inactivity watchdog set to [timeout],
/// monitors [target] via DeathWatch, and sends the request built by
/// [messageBuilder].
///
/// Guarantees that at most one of [onSuccess] or [onError] is invoked:
/// - Invokes [onSuccess] when [target] replies with a message of type [Res].
/// - Invokes [onError] with a [StateError] if [target] replies with an
///   unexpected message type.
/// - Invokes [onError] with a [TimeoutException] if [timeout] expires first.
/// - Invokes [onError] with a [StateError] if [target] terminates before
///   replying or if the temporary responder is stopped prematurely (for
///   example, when [parent] stops).
/// - Catches synchronous exceptions thrown by [messageBuilder], stops the
///   temporary responder, and forwards the error to [onError].
void askInternal<Msg extends RequestMessage<Msg>, Res>({
  required ActorSystem system,
  required ActorRef<Msg> target,
  required Msg Function(ActorRef<Res> replyTo) messageBuilder,
  required void Function(Res response) onSuccess,
  required void Function(Object error, StackTrace stackTrace) onError,
  Duration? timeout,
  AnyActorRef? parent,
}) {
  var settled = false;

  Behavior<Object?> tempFactory(ActorContext<Object?> tempCtx) {
    tempCtx.watch<Msg>(
      target: target,
      onTerminated: (signal) {
        return _AskTargetTerminated(signal);
      },
    );

    return Behavior((msg) {
      if (msg is _AskTargetTerminated) {
        if (!settled) {
          settled = true;
          onError(
            StateError(
              'Target actor ${msg.signal.ref} terminated before replying (${msg.signal.reason})',
            ),
            StackTrace.current,
          );
        }

        return Behavior.stopped();
      }

      if (!settled) {
        settled = true;
        if (msg is Res) {
          onSuccess(msg);
        } else {
          onError(
            StateError(
              'Expected reply of type $Res from $target, but received ${msg.runtimeType}: $msg',
            ),
            StackTrace.current,
          );
        }
      }

      return Behavior.stopped();
    });
  }

  final tempActor = parent != null
      ? system.spawnChild<Object?>(
          parent: parent,
          name: 'AskTemp_${target.name}',
          idleTimeout: timeout,
          factory: tempFactory,
        )
      : system.spawn<Object?>(
          'AskTemp_${target.name}',
          tempFactory,
          idleTimeout: timeout,
        );

  system.onTerminated(tempActor, (dead, reason) {
    if (settled) {
      return;
    }

    settled = true;
    if (reason is ForcefullyStopped && reason.cause == StopCause.idleTimeout) {
      onError(
        TimeoutException('Actor $target did not respond within $timeout'),
        StackTrace.current,
      );
    } else {
      onError(
        StateError('Ask aborted because temporary actor terminated ($reason)'),
        StackTrace.current,
      );
    }
  });

  final Msg message;
  try {
    message = messageBuilder(ActorRef<Res>.castFrom(tempActor));
  } on Object catch (error, stackTrace) {
    settled = true;
    system.stop(tempActor);
    onError(error, stackTrace);
    return;
  }

  system.send(target, message);
}

final class _AskTargetTerminated {
  final ActorTerminated<Object?> signal;

  const _AskTargetTerminated(this.signal);
}
