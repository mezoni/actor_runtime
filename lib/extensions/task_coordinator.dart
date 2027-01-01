import 'dart:async';
import 'dart:collection';

import '../actors.dart';
import 'abort_controller.dart';

/// Creates the underlying [Behavior] for a [TaskCoordinator] that serializes
/// asynchronous task execution inside [ctx] according to [strategy].
///
/// Eliminates race conditions, stale out-of-order responses, duplicate
/// executions, and unbounded queue growth by coordinating triggers through
/// single-threaded actor mailbox serialization and strict internal state
/// transitions.
///
/// - [ctx]: The [ActorContext] associated with the coordinator actor.
/// - [task]: The asynchronous [CoordinatedTask] callback invoked with each
///   accepted [Arg] and a cooperative `AbortSignal`.
/// - [strategy]: The [TaskCoordinatorStrategy] governing concurrency,
///   cancellation, and buffering behavior (`switchLatest`, `drop`, or
///   `enqueue`).
/// - [onDone]: Optional callback invoked on the actor thread when an active,
///   non-superseded [task] completes with [Res] for [Arg].
/// - [onError]: Optional callback invoked when an active [task] throws an
///   unhandled [error] with [stackTrace] for [Arg].
/// - [onDropped]: Optional callback invoked whenever a triggered [Arg] is
///   rejected by [strategy] (such as concurrent triggers under `drop` or
///   buffer overflow under `enqueue`).
/// - [debounce]: An optional delay window; rapid triggers reset the timer so
///   [task] starts only after triggers settle for this duration.
///
/// See also:
/// - `spawnTaskCoordinator`, a convenience extension method for spawning a
///   [TaskCoordinator] directly on an `ActorSystem` or `ActorContext`.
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

  ctx.onStop(machine.cancelAll);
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
  );
}

/// Signature of the asynchronous work executed by a [TaskCoordinator].
///
/// - [arg]: The input payload passed when triggering the task.
/// - [signal]: A cooperative [AbortSignal] that becomes aborted if the task
///   is superseded (such as under a `switchLatest` strategy) or when the
///   coordinator stops.
///
/// Returns a [Future] resolving to the computation result of type [Res].
typedef CoordinatedTask<Arg, Res> = Future<Res> Function(
  Arg arg,
  AbortSignal signal,
);

/// Concurrency strategy that acts as an asynchronous mutex, ignoring incoming
/// triggers while a task is already in flight.
///
/// Any trigger received while an active [Future] is still pending is rejected
/// immediately (invoking `onDropped` if provided) without interrupting the
/// running task. Once the active task settles, the coordinator accepts the
/// next trigger normally.
final class DropTaskStrategy extends TaskCoordinatorStrategy {
  /// Creates a [DropTaskStrategy] instance.
  const DropTaskStrategy();
}

/// Concurrency strategy that executes tasks strictly in order using a bounded
/// FIFO buffer of size [bufferCapacity], applying [overflowPolicy] when the
/// queue is full.
///
/// If no task is currently running, an incoming trigger starts immediately.
/// Subsequent triggers arriving while a task is in flight are placed into the
/// waiting buffer until [bufferCapacity] is reached, at which point
/// [overflowPolicy] determines whether the newest or oldest queued item is
/// discarded (notifying `onDropped`).
final class EnqueueTaskStrategy extends TaskCoordinatorStrategy {
  /// The maximum number of pending triggers held in the waiting queue while
  /// an active task is executing.
  final int bufferCapacity;

  /// The [TaskOverflowPolicy] applied when a new trigger arrives while the
  /// waiting buffer has reached [bufferCapacity].
  final TaskOverflowPolicy overflowPolicy;

  /// Creates an [EnqueueTaskStrategy] with the specified [bufferCapacity] and
  /// [overflowPolicy].
  ///
  /// - [bufferCapacity]: Maximum number of triggers that can wait in the FIFO
  ///   queue before overflow handling takes effect.
  /// - [overflowPolicy]: Policy dictating which trigger is dropped when the
  ///   buffer is full.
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

/// Concurrency strategy that cancels pending debounce timers, aborts any
/// active in-flight task via its `AbortSignal`, and discards stale responses
/// whenever a newer trigger arrives.
///
/// Advances an internal generation counter on every trigger so slow,
/// out-of-order completions from superseded tasks never invoke `onDone` or
/// `onError`. Ideal for live search inputs, typeaheads, and dependent UI
/// queries.
final class SwitchLatestTaskStrategy extends TaskCoordinatorStrategy {
  /// Creates a [SwitchLatestTaskStrategy] instance.
  const SwitchLatestTaskStrategy();
}

/// Client handle for triggering and controlling an underlying task-coordinator
/// actor that executes tasks accepting [Arg] and producing [Res].
///
/// Serializes task execution through single-threaded actor mailbox processing,
/// eliminating race conditions, stale responses, duplicate runs, and unbounded
/// queues without manual locks or boilerplate message types.
final class TaskCoordinator<Arg, Res> {
  final ActorSystem _system;
  final ActorRef<Object?> _ref;

  TaskCoordinator._(this._system, this._ref);

  /// The underlying [ActorRef] backing this coordinator actor.
  ActorRef<Object?> get ref {
    return _ref;
  }

  /// Cancels any pending debounce timer, clears queued tasks, and aborts the
  /// currently running task's `AbortController` without stopping the
  /// coordinator actor itself.
  ///
  /// The coordinator remains active and ready to accept subsequent [trigger]
  /// calls.
  void cancel() {
    _system.send(_ref, const _CancelAll());
  }

  /// Stops the underlying coordinator actor, cancels pending work, and aborts
  /// any currently running task.
  void stop() {
    _system.stop(_ref);
  }

  /// Submits [arg] to the coordinator for execution according to its configured
  /// [TaskCoordinatorStrategy].
  ///
  /// Depending on the active strategy and debounce window, [arg] may start
  /// immediately, reset a pending debounce timer, supersede an in-flight task
  /// (`switchLatest`), enter a bounded FIFO queue (`enqueue`), or be rejected
  /// via `onDropped` (`drop` or buffer overflow).
  void trigger(Arg arg) {
    _system.send(_ref, _TriggerTask<Arg>(arg));
  }
}

/// Concurrency strategy applied when a new task is triggered on a
/// [TaskCoordinator] while a previous execution or debounce window is still
/// active.
///
/// Choose one of the built-in strategies via its factory constructors:
/// - [TaskCoordinatorStrategy.switchLatest]: Cancels in-flight work and keeps
///   only the latest trigger (`switchMap`).
/// - [TaskCoordinatorStrategy.drop]: Ignores new triggers until the active
///   task settles (`exhaustMap`).
/// - [TaskCoordinatorStrategy.enqueue]: Buffers triggers in a bounded FIFO
///   queue for sequential execution (`concatMap`).
sealed class TaskCoordinatorStrategy {
  /// Base constructor for [TaskCoordinatorStrategy] subclasses.
  const TaskCoordinatorStrategy();

  /// Creates a [DropTaskStrategy] that ignores incoming triggers while a task
  /// is already running (`exhaustMap`), invoking `onDropped` for rejected
  /// triggers.
  const factory TaskCoordinatorStrategy.drop() = DropTaskStrategy;

  /// Creates an [EnqueueTaskStrategy] that buffers incoming triggers in a
  /// bounded FIFO queue of size [bufferCapacity] and executes them
  /// sequentially (`concatMap`), applying [overflowPolicy] when full.
  ///
  /// - [bufferCapacity]: Maximum number of pending triggers allowed in the
  ///   waiting queue while a task is executing.
  /// - [overflowPolicy]: The [TaskOverflowPolicy] governing which item is
  ///   dropped when the queue reaches [bufferCapacity].
  factory TaskCoordinatorStrategy.enqueue({
    required int bufferCapacity,
    required TaskOverflowPolicy overflowPolicy,
  }) = EnqueueTaskStrategy;

  /// Creates a [SwitchLatestTaskStrategy] that resets any pending debounce
  /// timer, aborts the active task's `AbortController`, and discards stale
  /// responses whenever a newer trigger arrives (`switchMap`).
  const factory TaskCoordinatorStrategy.switchLatest() =
      SwitchLatestTaskStrategy;
}

/// Policy applied when an incoming trigger arrives while an
/// `EnqueueTaskStrategy` FIFO buffer has reached `bufferCapacity`.
enum TaskOverflowPolicy {
  /// Discards the newly arriving trigger and invokes `onDropped` without
  /// disturbing tasks already queued in the buffer.
  dropNew,

  /// Evicts the oldest trigger at the head of the buffer (invoking `onDropped`
  /// for it) to make room for the newly arriving trigger at the tail.
  dropOldest,

  /// Throws a [StateError] on overflow, crashing the coordinator actor so an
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
      onDone: (res) {
        return _TaskSucceeded<Arg, Res>(generation, arg, res);
      },
      onError: (err, st) {
        return _TaskFailed(generation, arg, err, st);
      },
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

/// Convenience extension on [ActorContext] for spawning supervised child
/// [TaskCoordinator] instances bound to the parent actor's lifecycle.
extension TaskCoordinatorContextExtension<Msg> on ActorContext<Msg> {
  /// Spawns a supervised child [TaskCoordinator] named [name] owned by the
  /// current actor (`self`).
  ///
  /// The coordinator actor is lifecycle-bound as a child of this [ActorContext]
  /// and automatically stops when its parent stops, canceling any pending
  /// debounce timers and aborting active work.
  ///
  /// - [name]: A unique name identifying the child coordinator actor within
  ///   this context's supervision scope.
  /// - [task]: The asynchronous [CoordinatedTask] callback invoked with each
  ///   accepted [Arg] and a cooperative `AbortSignal`.
  /// - [strategy]: The [TaskCoordinatorStrategy] governing concurrency,
  ///   cancellation, and buffering behavior (`switchLatest`, `drop`, or
  ///   `enqueue`).
  /// - [onDone]: Optional callback invoked on the coordinator's actor thread
  ///   when an active, non-superseded [task] completes with [Res] for [Arg].
  /// - [onError]: Optional callback invoked when an active [task] throws an
  ///   unhandled [error] with [stackTrace] for [Arg].
  /// - [onDropped]: Optional callback invoked whenever a triggered [Arg] is
  ///   rejected by [strategy] (such as concurrent triggers under `drop` or
  ///   buffer overflow under `enqueue`).
  /// - [debounce]: An optional delay window; rapid triggers reset the timer so
  ///   [task] starts only after triggers settle for this duration.
  ///
  /// Returns a [TaskCoordinator] handle for triggering and controlling the
  /// spawned coordinator.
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
      (ctx) {
        return createTaskCoordinatorBehavior<Arg, Res>(
          ctx,
          task: task,
          strategy: strategy,
          onDone: onDone,
          onError: onError,
          onDropped: onDropped,
          debounce: debounce,
        );
      },
    );

    return TaskCoordinator<Arg, Res>._(system, ref);
  }
}

/// Convenience extension on [ActorSystem] for spawning root [TaskCoordinator]
/// instances at the top level of the actor hierarchy.
extension TaskCoordinatorSystemExtension on ActorSystem {
  /// Spawns a root [TaskCoordinator] named [name] at the top level of this
  /// [ActorSystem].
  ///
  /// Serializes asynchronous task execution through single-threaded actor
  /// mailbox processing, eliminating race conditions, stale responses,
  /// duplicate runs, and unbounded queues without manual locks.
  ///
  /// - [name]: A unique name identifying the root coordinator actor within
  ///   this [ActorSystem].
  /// - [task]: The asynchronous [CoordinatedTask] callback invoked with each
  ///   accepted [Arg] and a cooperative `AbortSignal`.
  /// - [strategy]: The [TaskCoordinatorStrategy] governing concurrency,
  ///   cancellation, and buffering behavior (`switchLatest`, `drop`, or
  ///   `enqueue`).
  /// - [onDone]: Optional callback invoked on the coordinator's actor thread
  ///   when an active, non-superseded [task] completes with [Res] for [Arg].
  /// - [onError]: Optional callback invoked when an active [task] throws an
  ///   unhandled [error] with [stackTrace] for [Arg].
  /// - [onDropped]: Optional callback invoked whenever a triggered [Arg] is
  ///   rejected by [strategy] (such as concurrent triggers under `drop` or
  ///   buffer overflow under `enqueue`).
  /// - [debounce]: An optional delay window; rapid triggers reset the timer so
  ///   [task] starts only after triggers settle for this duration.
  ///
  /// Returns a [TaskCoordinator] handle for triggering and controlling the
  /// spawned coordinator.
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
      (ctx) {
        return createTaskCoordinatorBehavior<Arg, Res>(
          ctx,
          task: task,
          strategy: strategy,
          onDone: onDone,
          onError: onError,
          onDropped: onDropped,
          debounce: debounce,
        );
      },
    );

    return TaskCoordinator<Arg, Res>._(this, ref);
  }
}
