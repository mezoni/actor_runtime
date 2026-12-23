import '../actors.dart';
import 'isolate_actor.dart';

/// Event-driven facade hiding actor references and isolate boundaries.
final class IsolateWorker<Req, Res> {
  final ActorSystem _system;

  final ActorRef<_WorkerEnvelope<Req, Res>> _ref;

  IsolateWorker._(this._system, this._ref);

  /// Sends [message] to the reusable worker actor in the isolate and invokes
  /// [onDone] with the reply or [onError] if processing fails or times out.
  void execute(
    Req message, {
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    Duration? timeout,
  }) {
    _system.request<_WorkerEnvelope<Req, Res>, _WorkerOutcome<Res>>(
      _ref,
      (ActorRef<_WorkerOutcome<Res>> replyTo) =>
          _WorkerEnvelope<Req, Res>(message, replyTo),
      timeout: timeout,
      onDone: (_WorkerOutcome<Res> outcome) {
        switch (outcome) {
          case _WorkerSuccess<Res>(:final value):
            onDone(value);
          case _WorkerFailure<Res>(:final error, :final stackTrace):
            onError(error, stackTrace);
        }
      },
      onError: onError,
    );
  }

  /// Stops the worker actor and terminates its backing isolate.
  void stop() => _system.stop(_ref);
}

final class _WorkerEnvelope<Req, Res>
    implements IsolateMessage<_WorkerEnvelope<Req, Res>> {
  final Req payload;

  @override
  final ActorRef<_WorkerOutcome<Res>> replyTo;

  const _WorkerEnvelope(this.payload, this.replyTo);

  @override
  _WorkerEnvelope<Req, Res> copyWith(ActorRef<Object?> replyTo) =>
      _WorkerEnvelope<Req, Res>(payload, replyTo.castTo());
}

sealed class _WorkerOutcome<T> {
  const _WorkerOutcome();
}

final class _WorkerSuccess<T> extends _WorkerOutcome<T> {
  final T value;
  const _WorkerSuccess(this.value);
}

final class _WorkerFailure<T> extends _WorkerOutcome<T> {
  final Object error;
  final StackTrace stackTrace;
  const _WorkerFailure(this.error, this.stackTrace);
}

extension IsolateWorkerExtension on ActorSystem {
  /// Spawns a stateless request-reply worker in a dedicated isolate on top of
  /// [spawnInIsolate].
  IsolateWorker<Req, Res> spawnIsolateWorker<Req, Res>(
    String name,
    Res Function(Req message) handler,
  ) {
    final ref = spawnInIsolate<_WorkerEnvelope<Req, Res>>(
      name,
      (ActorContext<_WorkerEnvelope<Req, Res>> ctx) =>
          Behavior<_WorkerEnvelope<Req, Res>>((_WorkerEnvelope<Req, Res> msg) {
        try {
          final value = handler(msg.payload);
          ctx.send(msg.replyTo, _WorkerSuccess<Res>(value));
        } catch (error, stackTrace) {
          ctx.send(msg.replyTo, _WorkerFailure<Res>(error, stackTrace));
        }
        return Behavior.same();
      }),
    );

    return IsolateWorker._(this, ref);
  }
}
