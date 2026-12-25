import 'dart:async';

import '../actors.dart';
import 'isolate_actor.dart';

/// Handle to an active background computation running inside a dedicated
/// physical `Isolate`.
///
/// Returned by [IsolateWorkerExtension.spawnIsolateWorker] to provide
/// explicit cancellation control over an in-flight isolated task. Once the
/// task finishes or fails, the backing `Isolate` and local proxy actor
/// terminate automatically without requiring manual cleanup.
///
/// Calling [stop] before completion immediately terminates the local proxy
/// actor and kills the backing `Isolate`, delivering an abortion error to the
/// caller's `onError` callback.
final class IsolateWorker {
  final ActorSystem _system;

  final AnyActorRef _ref;

  IsolateWorker._(this._system, this._ref);

  /// Aborts the in-flight computation by stopping the local proxy actor and
  /// terminating the backing background `Isolate`.
  ///
  /// If the task has not yet completed, the caller's `onError` callback is
  /// invoked with a [StateError] indicating that the worker stopped before
  /// replying.
  ///
  /// Idempotent: subsequent calls after the worker has already completed or
  /// stopped have no effect.
  void stop() {
    _system.stop(_ref);
  }
}

sealed class _WorkerProtocol<Req, Res>
    implements RequestMessage<_WorkerProtocol<Req, Res>> {
  const _WorkerProtocol();
}

final class _WorkerRequest<Req, Res> extends _WorkerProtocol<Req, Res> {
  final Req payload;

  @override
  final ActorRef<_WorkerOutcome<Res>> replyTo;

  const _WorkerRequest(this.payload, this.replyTo);

  @override
  _WorkerRequest<Req, Res> withReplyTo(ActorRef<Object?> replyTo) {
    return _WorkerRequest<Req, Res>(payload, replyTo.castTo());
  }
}

sealed class _WorkerOutcome<T> {
  const _WorkerOutcome();
}

final class _WorkerSuccess<T> extends _WorkerOutcome<T> {
  final T value;

  _WorkerSuccess(this.value);
}

final class _WorkerFailure<T> extends _WorkerOutcome<T> {
  final Object error;
  final StackTrace stackTrace;

  _WorkerFailure(this.error, this.stackTrace);
}

/// Convenience extension on [ActorSystem] for offloading single-execution
/// synchronous or asynchronous tasks to dedicated background `Isolate`s.
extension IsolateWorkerExtension on ActorSystem {
  /// Spawns a background [IsolateWorker] named [name] that immediately executes
  /// [task] with [input] inside a dedicated physical `Isolate`.
  ///
  /// Coordinates execution, outcome routing, and automatic cleanup:
  /// - **Non-blocking execution:** Runs [task] (supporting both synchronous
  ///   values and `Future<Res>`) on a separate worker `Isolate` so the host
  ///   event loop remains responsive.
  /// - **Outcome delivery:** Invokes [onDone] with the computed [Res] on
  ///   success, or [onError] if [task] throws, exceeds [timeout], or is
  ///   aborted via [IsolateWorker.stop].
  /// - **Automatic teardown:** Terminates the isolated actor and its backing
  ///   `Isolate` immediately once [task] completes or fails.
  ///
  /// Note: [input], the resolved [Res], any thrown error objects, and the
  /// [task] closure must satisfy Dart's `Isolate.spawn` and `SendPort.send`
  /// object-transfer constraints.
  IsolateWorker spawnIsolateWorker<Req, Res>(
    String name,
    Req input,
    FutureOr<Res> Function(Req message) task, {
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    Duration? timeout,
  }) {
    final ref = spawnInIsolate<_WorkerProtocol<Req, Res>>(
      name,
      _buildWorkerBehavior<Req, Res>(task),
    );

    request<_WorkerProtocol<Req, Res>, _WorkerOutcome<Res>>(
      ref,
      (replyTo) {
        return _WorkerRequest<Req, Res>(input, replyTo);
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

    return IsolateWorker._(this, ref);
  }

  static BehaviorFactory<_WorkerProtocol<Req, Res>>
      _buildWorkerBehavior<Req, Res>(
    FutureOr<Res> Function(Req message) task,
  ) {
    return (ctx) {
      return Behavior<_WorkerProtocol<Req, Res>>((msg) {
        switch (msg) {
          case _WorkerRequest<Req, Res>(:final payload, :final replyTo):
            try {
              final outcome = task(payload);
              if (outcome is Future<Res>) {
                unawaited(
                  outcome.then(
                    (value) {
                      ctx.send(replyTo, _WorkerSuccess<Res>(value));
                      ctx.stop(ctx.self);
                    },
                    onError: (Object err, StackTrace st) {
                      ctx.send(replyTo, _WorkerFailure<Res>(err, st));
                      ctx.stop(ctx.self);
                    },
                  ),
                );

                return Behavior.same();
              }

              ctx.send(replyTo, _WorkerSuccess<Res>(outcome));
            } catch (error, stackTrace) {
              ctx.send(replyTo, _WorkerFailure<Res>(error, stackTrace));
            }

            return Behavior.stopped();
        }
      });
    };
  }
}
