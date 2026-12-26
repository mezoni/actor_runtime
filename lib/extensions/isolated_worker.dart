import 'dart:async';

import '../actors.dart';
import 'isolated_actor.dart';

export 'isolated_actor.dart';

/// Handle to an active single-execution background computation running inside
/// an isolated execution environment driven by a [HostAdapter].
final class IsolatedWorker {
  final ActorSystem _system;
  final AnyActorRef _ref;

  IsolatedWorker._(this._system, this._ref);

  /// Aborts the in-flight computation by stopping the local proxy actor and
  /// terminating the backing isolated environment.
  ///
  /// Idempotent: subsequent calls after completion or stop have no effect.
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

  const _WorkerSuccess(this.value);
}

final class _WorkerFailure<T> extends _WorkerOutcome<T> {
  final Object error;
  final StackTrace stackTrace;

  const _WorkerFailure(this.error, this.stackTrace);
}

/// Platform-agnostic extension on [ActorSystem] for offloading single-execution
/// synchronous or asynchronous tasks to any isolated environment driven by a [HostAdapter].
extension IsolatedWorkerExtension on ActorSystem {
  /// Spawns a background [IsolatedWorker] named [name] that executes [task]
  /// with [input] inside an isolated environment driven by [adapter].
  IsolatedWorker spawnIsolatedWorker<Req, Res>(
    String name,
    Req input,
    FutureOr<Res> Function(Req message) task, {
    required HostAdapter adapter,
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    Duration? timeout,
  }) {
    final ref = spawnIsolated<_WorkerProtocol<Req, Res>>(
      name,
      _buildWorkerBehavior<Req, Res>(task),
      adapter: adapter,
    );

    ask<_WorkerProtocol<Req, Res>, _WorkerOutcome<Res>>(
      ref,
      _WorkerRequest<Req, Res>(input),
      timeout: timeout,
      onDone: (outcome) => _handleAskDone(ref, outcome, onDone, onError),
      onError: (error, stackTrace) =>
          _handleAskError(ref, error, stackTrace, onError),
    );

    return IsolatedWorker._(this, ref);
  }

  void _handleAskDone<Res>(
    AnyActorRef ref,
    _WorkerOutcome<Res> outcome,
    void Function(Res response) onDone,
    void Function(Object error, StackTrace stackTrace) onError,
  ) {
    stop(ref);
    switch (outcome) {
      case _WorkerSuccess<Res>(:final value):
        onDone(value);
      case _WorkerFailure<Res>(:final error, :final stackTrace):
        onError(error, stackTrace);
    }
  }

  void _handleAskError(
    AnyActorRef ref,
    Object error,
    StackTrace stackTrace,
    void Function(Object error, StackTrace stackTrace) onError,
  ) {
    stop(ref);
    onError(error, stackTrace);
  }

  static BehaviorFactory<_WorkerProtocol<Req, Res>>
      _buildWorkerBehavior<Req, Res>(
    FutureOr<Res> Function(Req message) task,
  ) {
    return (ctx) {
      return Behavior<_WorkerProtocol<Req, Res>>(
        (msg) => _onWorkerMessage<Req, Res>(ctx, msg, task),
      );
    };
  }

  static Behavior<_WorkerProtocol<Req, Res>> _onWorkerMessage<Req, Res>(
    ActorContext<_WorkerProtocol<Req, Res>> ctx,
    _WorkerProtocol<Req, Res> msg,
    FutureOr<Res> Function(Req message) task,
  ) {
    switch (msg) {
      case _WorkerRequest<Req, Res>(:final payload):
        return _executeTask<Req, Res>(ctx, msg, payload, task);
    }
  }

  static Behavior<_WorkerProtocol<Req, Res>> _executeTask<Req, Res>(
    ActorContext<_WorkerProtocol<Req, Res>> ctx,
    _WorkerRequest<Req, Res> msg,
    Req payload,
    FutureOr<Res> Function(Req message) task,
  ) {
    try {
      final outcome = task(payload);
      if (outcome is Future<Res>) {
        unawaited(_awaitAsyncTask<Req, Res>(ctx, msg, outcome));
        return Behavior.same();
      }
      msg.reply(ctx, _WorkerSuccess<Res>(outcome));
    } catch (error, stackTrace) {
      msg.reply(ctx, _WorkerFailure<Res>(error, stackTrace));
    }
    return Behavior.same();
  }

  static Future<void> _awaitAsyncTask<Req, Res>(
    ActorContext<_WorkerProtocol<Req, Res>> ctx,
    _WorkerRequest<Req, Res> msg,
    Future<Res> future,
  ) async {
    try {
      final value = await future;
      msg.reply(ctx, _WorkerSuccess<Res>(value));
    } catch (error, stackTrace) {
      msg.reply(ctx, _WorkerFailure<Res>(error, stackTrace));
    }
  }
}
