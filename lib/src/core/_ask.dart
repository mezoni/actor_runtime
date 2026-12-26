import '_time.dart';
import 'actor_context.dart';
import 'actor_ref.dart';
import 'actor_system.dart';
import 'behavior.dart';
import 'message_envelope.dart';
import 'termination.dart';

/// Core implementation of the request-response (`ask`) pattern.
///
/// Spawns a short-lived responder actor (either as a child of [parent] or at
/// the root level of [system]) with an inactivity watchdog set to [timeout],
/// monitors [target] via DeathWatch, binds [tempActor] as the reply address
/// on [request], and sends it to [target].
///
/// Guarantees that at most one of [onDone] or [onError] is invoked:
/// - Invokes [onDone] when [target] replies with a message of type [Res].
/// - Invokes [onError] with a [StateError] if [target] replies with an
///   unexpected message type.
/// - Invokes [onError] with a [TimeoutException] if [timeout] expires first.
/// - Invokes [onError] with a [StateError] if [target] terminates before
///   replying or if the temporary responder is stopped prematurely (for
///   example, when [parent] stops).
void askInternal<Msg, Res>(
  ActorSystem system,
  ActorRef<Msg> target,
  MessageEnvelope<Msg, Res> request, {
  required void Function(Res response) onDone,
  required void Function(Object error, StackTrace stackTrace) onError,
  Duration? timeout,
  AnyActorRef? parent,
}) {
  final contract = MessageEnvelopeUtils.getContract(request);
  if (contract != MessagingContract.unbound) {
    throw StateError(
      'Expected an unbound MessageEnvelope for ${request.runtimeType}, but got ${contract.name}.',
    );
  }

  var isCompleted = false;
  Behavior<Object?> tempFactory(ActorContext<Object?> tempCtx) {
    tempCtx.watch<Msg>(
      target: target,
      onTerminated: (signal) {
        return _AskTargetTerminated(signal);
      },
    );

    return Behavior((msg) {
      if (msg is _AskTargetTerminated) {
        if (!isCompleted) {
          isCompleted = true;
          onError(
            StateError(
              'Target actor ${msg.signal.ref} terminated before replying (${msg.signal.reason})',
            ),
            StackTrace.current,
          );
        }

        return Behavior.stopped();
      }

      if (!isCompleted) {
        isCompleted = true;
        if (msg is Res) {
          onDone(msg);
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
    if (isCompleted) {
      return;
    }

    isCompleted = true;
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

  MessageEnvelopeUtils.bindWithReply(request, tempActor);
  system.send(target, request as Msg);
}

final class _AskTargetTerminated {
  final ActorTerminated<Object?> signal;

  const _AskTargetTerminated(this.signal);
}
