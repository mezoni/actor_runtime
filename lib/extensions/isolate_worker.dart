import '../actors.dart';
import 'isolate_actor.dart';

/// High-level, event-driven facade over `spawnInIsolate` that hides [ActorRef],
/// [RequestMessage] envelopes, and `Isolate` boundaries behind a simple
/// request-response API.
///
/// Ideal for offloading CPU-bound tasks (such as JSON parsing, cryptography,
/// image processing, or heavy calculations) to a reusable background worker
/// isolate without manually defining actor message protocols.
///
/// Obtain an instance via [IsolateWorkerExtension.spawnIsolateWorker] and call
/// [stop] when the worker is no longer needed to terminate the backing isolate.
final class IsolateWorker<Req, Res> {
  final ActorSystem _system;

  final ActorRef<_WorkerEnvelope<Req, Res>> _ref;

  IsolateWorker._(this._system, this._ref);

  /// Dispatches [message] to the background worker isolate and invokes either
  /// [onDone] with the computed [Res] or [onError] if execution throws or
  /// exceeds [timeout].
  ///
  /// Exceptions thrown inside the worker's handler are caught in the isolate
  /// and forwarded to [onError] without crashing or terminating the reusable
  /// worker isolate, allowing subsequent [execute] calls to proceed normally.
  void execute(
    Req message, {
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    Duration? timeout,
  }) {
    _system.request<_WorkerEnvelope<Req, Res>, _WorkerOutcome<Res>>(
      _ref,
      (replyTo) {
        return _WorkerEnvelope<Req, Res>(message, replyTo);
      },
      timeout: timeout,
      onDone: (outcome) {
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

  /// Stops the underlying proxy actor and terminates the background worker
  /// isolate.
  ///
  /// Idempotent: subsequent calls after the worker has stopped have no effect.
  void stop() {
    _system.stop(_ref);
  }
}

final class _WorkerEnvelope<Req, Res>
    implements RequestMessage<_WorkerEnvelope<Req, Res>> {
  final Req payload;

  @override
  final ActorRef<_WorkerOutcome<Res>> replyTo;

  _WorkerEnvelope(this.payload, this.replyTo);

  @override
  _WorkerEnvelope<Req, Res> withReplyTo(ActorRef<Object?> replyTo) {
    return _WorkerEnvelope<Req, Res>(payload, replyTo.castTo());
  }
}

final class _WorkerFailure<T> extends _WorkerOutcome<T> {
  final Object error;
  final StackTrace stackTrace;

  _WorkerFailure(this.error, this.stackTrace);
}

sealed class _WorkerOutcome<T> {
  const _WorkerOutcome();
}

final class _WorkerSuccess<T> extends _WorkerOutcome<T> {
  final T value;

  const _WorkerSuccess(this.value);
}

/// Convenience extension on [ActorSystem] for spawning reusable stateless
/// request-reply background workers backed by dedicated [Isolate]s.
extension IsolateWorkerExtension on ActorSystem {
  /// Spawns a reusable background worker named [name] inside a dedicated
  /// physical [Isolate] that processes incoming [Req] payloads with [handler]
  /// and returns [Res] outcomes.
  ///
  /// Unlike raw [spawnInIsolate], exceptions thrown by [handler] are caught per
  /// request and delivered to the caller's `onError` callback without killing
  /// the worker isolate. Both [Req] and [Res] (as well as any thrown error
  /// objects and [handler] closure) must satisfy Dart's [Isolate.spawn] and
  /// [SendPort.send] object-transfer constraints.
  IsolateWorker<Req, Res> spawnIsolateWorker<Req, Res>(
    String name,
    Res Function(Req message) handler,
  ) {
    final ref = spawnInIsolate<_WorkerEnvelope<Req, Res>>(
      name,
      (ctx) {
        return Behavior<_WorkerEnvelope<Req, Res>>((msg) {
          try {
            final value = handler(msg.payload);
            ctx.send(msg.replyTo, _WorkerSuccess<Res>(value));
          } catch (error, stackTrace) {
            ctx.send(msg.replyTo, _WorkerFailure<Res>(error, stackTrace));
          }

          return Behavior.same();
        });
      },
    );

    return IsolateWorker._(this, ref);
  }
}
