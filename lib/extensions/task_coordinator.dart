import 'dart:async';
import 'dart:collection';

import '../actors.dart';
import 'abort_controller.dart';

/// Creates the underlying [Behavior] for a [TaskCoordinator].
Behavior<Object?> createTaskCoordinatorBehavior<Arg, Res>(
  ActorContext<Object?> ctx, {
  required CoordinatedTask<Arg, Res> task,
  required TaskCoordinatorStrategy strategy,
  void Function(Res result, Arg arg)? onDone,
  void Function(Object error, StackTrace stackTrace, Arg arg)? onError,
  void Function(Arg arg)? onDropped,
  Duration? debounce,
}) {
  if (debounce != null && debounce.isNegative) {
    throw ArgumentError.value(
      debounce,
      'debounce',
      'Must not be negative.',
    );
  }

  final machine = _TaskCoordinatorMachine<Arg, Res>(
    ctx,
    task: task,
    strategy: strategy,
    onDone: onDone,
    onError: onError,
    onDropped: onDropped,
    debounce: debounce,
  );

  return Behavior<Object?>(
    (rawMsg) {
      if (rawMsg is _TriggerTask<Arg>) {
        machine.onTrigger(rawMsg.arg);
        return Behavior.same();
      }

      if (rawMsg is _DebounceTick<Arg>) {
        machine.onDebounceTick(rawMsg.generation, rawMsg.arg);
        return Behavior.same();
      }

      if (rawMsg is _TaskSucceeded<Arg, Res>) {
        machine.onSucceeded(rawMsg.generation, rawMsg.arg, rawMsg.result);
        return Behavior.same();
      }

      if (rawMsg is _TaskFailed<Arg>) {
        machine.onFailed(
          rawMsg.generation,
          rawMsg.arg,
          rawMsg.error,
          rawMsg.stackTrace,
        );
        return Behavior.same();
      }

      if (rawMsg is _CancelAll) {
        machine.cancelAll();
        return Behavior.same();
      }

      return Behavior.unhandled();
    },
    onStop: machine.cancelAll,
  );
}

/// Signature of the asynchronous work executed by a [TaskCoordinator].
typedef CoordinatedTask<Arg, Res> = Future<Res> Function(
  Arg arg,
  AbortSignal signal,
);

/// Strategy that ignores incoming triggers while a task is already running.
final class DropTaskStrategy extends TaskCoordinatorStrategy {
  const DropTaskStrategy();
}

/// Strategy that buffers incoming triggers in a bounded FIFO queue of size
/// [bufferCapacity] and applies [overflowPolicy] when full.
final class EnqueueTaskStrategy extends TaskCoordinatorStrategy {
  final int bufferCapacity;
  final TaskOverflowPolicy overflowPolicy;

  EnqueueTaskStrategy({
    required this.bufferCapacity,
    required this.overflowPolicy,
  }) {
    if (bufferCapacity <= 0) {
      throw ArgumentError.value(
        bufferCapacity,
        'bufferCapacity',
        'Must be greater than zero.',
      );
    }
  }
}

/// Strategy that cancels pending debounce timers and aborts active tasks when
/// superseded by a newer trigger.
final class SwitchLatestTaskStrategy extends TaskCoordinatorStrategy {
  const SwitchLatestTaskStrategy();
}

/// Handle for triggering and controlling a [TaskCoordinator] actor.
final class TaskCoordinator<Arg, Res> {
  final ActorSystem _system;
  final ActorRef<Object?> _ref;

  TaskCoordinator._(this._system, this._ref);

  /// The underlying actor reference backing this coordinator.
  ActorRef<Object?> get ref => _ref;

  /// Cancels any pending debounce timer, clears queued tasks, and aborts the
  /// currently running [AbortController] without stopping the coordinator actor.
  void cancel() {
    _system.send(_ref, const _CancelAll());
  }

  /// Stops the coordinator actor and aborts any active work.
  void stop() {
    _system.stop(_ref);
  }

  /// Submits [arg] to the coordinator according to its [TaskCoordinatorStrategy].
  void trigger(Arg arg) {
    _system.send(_ref, _TriggerTask<Arg>(arg));
  }
}

/// Strategy applied when a new task is triggered on a [TaskCoordinator] while
/// a previous execution or debounce window is still active.
sealed class TaskCoordinatorStrategy {
  const TaskCoordinatorStrategy();

  /// Ignores incoming triggers while a task is already running (`exhaustMap`).
  const factory TaskCoordinatorStrategy.drop() = DropTaskStrategy;

  /// Queues incoming triggers in a bounded FIFO buffer of size [bufferCapacity]
  /// and executes them sequentially one after another (`concatMap`), applying
  /// [overflowPolicy] when the queue is full.
  factory TaskCoordinatorStrategy.enqueue({
    required int bufferCapacity,
    required TaskOverflowPolicy overflowPolicy,
  }) = EnqueueTaskStrategy;

  /// Cancels any pending debounce timer and aborts the active [AbortController],
  /// superseding previous runs with the latest trigger (`switchMap`).
  const factory TaskCoordinatorStrategy.switchLatest() =
      SwitchLatestTaskStrategy;
}

/// Policy applied when an incoming trigger arrives while an
/// [EnqueueTaskStrategy] FIFO buffer has reached `bufferCapacity`.
enum TaskOverflowPolicy {
  /// Discards the newly arriving trigger and invokes `onDropped` without
  /// disturbing tasks already queued in the buffer.
  dropNew,

  /// Evicts the oldest trigger at the head of the buffer (invoking `onDropped`
  /// for it) to make room for the newly arriving trigger at the tail.
  dropOldest,

  /// Throws a [StateError] on overflow, crashing the coordinator so an
  /// enclosing supervisor can decide whether to stop, restart, or escalate.
  throwError,
}

final class _CancelAll {
  const _CancelAll();
}

final class _DebounceTick<Arg> {
  final int generation;
  final Arg arg;
  const _DebounceTick(this.generation, this.arg);
}

final class _TaskCoordinatorMachine<Arg, Res> {
  final ActorContext<Object?> ctx;
  final CoordinatedTask<Arg, Res> task;
  final TaskCoordinatorStrategy strategy;
  final void Function(Res result, Arg arg)? onDone;
  final void Function(Object error, StackTrace stackTrace, Arg arg)? onError;
  final void Function(Arg arg)? onDropped;
  final Duration? debounce;

  final Queue<Arg> _queue = ListQueue<Arg>();
  int _generation = 0;
  bool _isRunning = false;
  Timer? _debounceTimer;
  AbortController? _activeAbort;

  _TaskCoordinatorMachine(
    this.ctx, {
    required this.task,
    required this.strategy,
    required this.onDone,
    required this.onError,
    required this.onDropped,
    required this.debounce,
  });

  void cancelAll() {
    _generation++;
    _cancelDebounceTimer();
    _abortActiveTask();
    _clearActiveExecution();
    _queue.clear();
  }

  void onDebounceTick(int generation, Arg arg) {
    if (generation != _generation) {
      return;
    }
    _debounceTimer = null;
    _startTask(generation, arg);
  }

  void onFailed(int generation, Arg arg, Object error, StackTrace stackTrace) {
    if (generation != _generation) {
      return;
    }
    _clearActiveExecution();
    onError?.call(error, stackTrace, arg);
    _drainNextIfQueued();
  }

  void onSucceeded(int generation, Arg arg, Res result) {
    if (generation != _generation) {
      return;
    }
    _clearActiveExecution();
    onDone?.call(result, arg);
    _drainNextIfQueued();
  }

  void onTrigger(Arg arg) {
    switch (strategy) {
      case DropTaskStrategy():
        if (_isRunning || _debounceTimer != null) {
          onDropped?.call(arg);
          return;
        }
        _scheduleOrStart(arg);

      case SwitchLatestTaskStrategy():
        _cancelDebounceTimer();
        _abortActiveTask();
        _scheduleOrStart(arg);

      case EnqueueTaskStrategy(:final bufferCapacity, :final overflowPolicy):
        if (_isRunning || _debounceTimer != null || _queue.isNotEmpty) {
          _enqueueArg(arg,
              bufferCapacity: bufferCapacity, overflowPolicy: overflowPolicy);
          return;
        }
        _scheduleOrStart(arg);
    }
  }

  void _abortActiveTask() {
    _activeAbort
        ?.abort(AbortException('Superseded or cancelled by TaskCoordinator'));
    _activeAbort = null;
  }

  void _cancelDebounceTimer() {
    _debounceTimer?.cancel();
    _debounceTimer = null;
  }

  void _clearActiveExecution() {
    _isRunning = false;
    _activeAbort = null;
  }

  void _drainNextIfQueued() {
    if (_queue.isEmpty) {
      return;
    }
    _scheduleOrStart(_queue.removeFirst());
  }

  void _enqueueArg(
    Arg arg, {
    required int bufferCapacity,
    required TaskOverflowPolicy overflowPolicy,
  }) {
    if (_queue.length < bufferCapacity) {
      _queue.addLast(arg);
      return;
    }
    switch (overflowPolicy) {
      case TaskOverflowPolicy.dropNew:
        onDropped?.call(arg);
      case TaskOverflowPolicy.dropOldest:
        final evicted = _queue.removeFirst();
        onDropped?.call(evicted);
        _queue.addLast(arg);
      case TaskOverflowPolicy.throwError:
        throw StateError(
          'TaskCoordinator queue overflow: exceeded capacity of $bufferCapacity tasks.',
        );
    }
  }

  void _scheduleOrStart(Arg arg) {
    final gen = ++_generation;
    final delay = debounce;
    if (delay != null && delay > Duration.zero) {
      _debounceTimer = ctx.scheduleSelf(_DebounceTick(gen, arg), delay);
      return;
    }
    _startTask(gen, arg);
  }

  void _startTask(int generation, Arg arg) {
    _isRunning = true;
    final controller = AbortController();
    _activeAbort = controller;
    ctx.pipeToSelf(
      task(arg, controller.signal),
      onDone: (res) => _TaskSucceeded<Arg, Res>(generation, arg, res),
      onError: (err, st) => _TaskFailed(generation, arg, err, st),
    );
  }
}

final class _TaskFailed<Arg> {
  final int generation;
  final Arg arg;
  final Object error;
  final StackTrace stackTrace;
  const _TaskFailed(this.generation, this.arg, this.error, this.stackTrace);
}

final class _TaskSucceeded<Arg, Res> {
  final int generation;
  final Arg arg;
  final Res result;
  const _TaskSucceeded(this.generation, this.arg, this.result);
}

final class _TriggerTask<Arg> {
  final Arg arg;
  const _TriggerTask(this.arg);
}

/// Convenience extension on [ActorContext] for spawning child [TaskCoordinator]
/// instances bound to the parent actor's lifecycle.
extension TaskCoordinatorContextExtension<ParentMsg>
    on ActorContext<ParentMsg> {
  /// Spawns a child [TaskCoordinator] named [name] owned by this actor (`self`).
  TaskCoordinator<Arg, Res> spawnTaskCoordinator<Arg, Res>(
    String name, {
    required CoordinatedTask<Arg, Res> task,
    required TaskCoordinatorStrategy strategy,
    void Function(Res result, Arg arg)? onDone,
    void Function(Object error, StackTrace stackTrace, Arg arg)? onError,
    void Function(Arg arg)? onDropped,
    Duration? debounce,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) => createTaskCoordinatorBehavior<Arg, Res>(
        ctx,
        task: task,
        strategy: strategy,
        onDone: onDone,
        onError: onError,
        onDropped: onDropped,
        debounce: debounce,
      ),
    );

    return TaskCoordinator<Arg, Res>._(system, ref);
  }
}

/// Convenience extension on [ActorSystem] for spawning root [TaskCoordinator]
/// instances at the top level of the actor hierarchy.
extension TaskCoordinatorSystemExtension on ActorSystem {
  /// Spawns a root [TaskCoordinator] named [name] on this [ActorSystem].
  TaskCoordinator<Arg, Res> spawnTaskCoordinator<Arg, Res>(
    String name, {
    required CoordinatedTask<Arg, Res> task,
    required TaskCoordinatorStrategy strategy,
    void Function(Res result, Arg arg)? onDone,
    void Function(Object error, StackTrace stackTrace, Arg arg)? onError,
    void Function(Arg arg)? onDropped,
    Duration? debounce,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) => createTaskCoordinatorBehavior<Arg, Res>(
        ctx,
        task: task,
        strategy: strategy,
        onDone: onDone,
        onError: onError,
        onDropped: onDropped,
        debounce: debounce,
      ),
    );

    return TaskCoordinator<Arg, Res>._(this, ref);
  }
}
