import 'dart:async';

import '../actors.dart';
import 'isolate_actor.dart';

/// Handle to a single active background computation running inside a
/// dedicated `Isolate`.
///
/// Returned by `spawnIsolateWorker` to provide explicit lifecycle and
/// cancellation control over an in-flight isolated task. Once the task
/// finishes or fails, the backing `Isolate` and its supervising proxy actor
/// terminate automatically without requiring manual cleanup.
///
/// Calling [stop] before completion immediately stops the proxy actor, kills
/// the backing `Isolate` mid-execution, and delivers an error to the caller's
/// `onError` callback.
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

sealed class _WorkerProtocol<Req, Res> implements IMessageEnvelope {}

final class _WorkerRequest<Req, Res> extends _WorkerProtocol<Req, Res>
    with MessageEnvelope<_WorkerProtocol<Req, Res>, _WorkerOutcome<Res>> {
  final Req payload;

  _WorkerRequest(this.payload);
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
/// synchronous or asynchronous tasks to dedicated background [Isolate]s.
extension IsolateWorkerExtension on ActorSystem {
  /// Spawns a background [IsolateWorker] named [name] that immediately executes
  /// [task] with [input] inside a dedicated [Isolate].
  ///
  /// Coordinates execution, outcome routing, and automatic cleanup:
  /// - **Non-blocking execution:** Runs [task] (supporting both synchronous
  ///   values and `Future<Res>`) on a separate worker [Isolate] so the host
  ///   event loop remains responsive.
  /// - **Outcome delivery:** Invokes [onDone] with the computed [Res] on
  ///   success, or [onError] if [task] throws, exceeds [timeout], or is
  ///   aborted via `IsolateWorker.stop`.
  /// - **Automatic teardown:** Terminates the supervising actor and kills its
  ///   backing [Isolate] immediately once [task] completes, fails, or is
  ///   stopped.
  ///
  /// Note: [input], the resolved [Res], any thrown error objects, and the
  /// [task] closure must satisfy Dart's `Isolate.spawn` and `SendPort.send`
  /// object-transfer constraints.
  ///
  /// - [name]: A unique name identifying the supervising proxy actor within
  ///   this [ActorSystem].
  /// - [input]: The argument passed to [task] inside the background [Isolate].
  /// - [task]: The top-level or static computation function to execute.
  /// - [onDone]: Callback invoked on the host [ActorSystem] when [task]
  ///   completes with [Res].
  /// - [onError]: Callback invoked if [task] throws, times out after
  ///   [timeout], or is canceled via `stop()`.
  /// - [timeout]: Maximum duration to wait for [task] before aborting the
  ///   worker and reporting a timeout error to [onError].
  ///
  /// Returns an [IsolateWorker] handle for monitoring or forcibly stopping the
  /// running [Isolate].
  IsolateWorker spawnIsolateWorker<Req, Res>(
    String name,
    Req input,
    FutureOr<Res> Function(Req message) task, {
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    required Duration timeout,
  }) {
    final ref = spawnInIsolate<_WorkerProtocol<Req, Res>>(
      name,
      _buildWorkerBehavior<Req, Res>(task),
    );

    ask<_WorkerProtocol<Req, Res>, _WorkerOutcome<Res>>(
      ref,
      _WorkerRequest<Req, Res>(input),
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
          case _WorkerRequest<Req, Res>(:final payload):
            try {
              final outcome = task(payload);
              if (outcome is Future<Res>) {
                unawaited(
                  outcome.then(
                    (value) {
                      msg.reply(ctx, _WorkerSuccess<Res>(value));
                      ctx.stop(ctx.self);
                    },
                    onError: (Object err, StackTrace st) {
                      msg.reply(ctx, _WorkerFailure<Res>(err, st));
                      ctx.stop(ctx.self);
                    },
                  ),
                );

                return Behavior.same();
              }

              msg.reply(ctx, _WorkerSuccess<Res>(outcome));
            } catch (error, stackTrace) {
              msg.reply(ctx, _WorkerFailure<Res>(error, stackTrace));
            }

            return Behavior.stopped();
        }
      });
    };
  }
}
