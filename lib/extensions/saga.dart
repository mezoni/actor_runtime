import 'dart:async';

import '../actors.dart';

/// Creates a self-contained coordinator [Behavior] that executes [steps]
/// sequentially and orchestrates reverse-order compensation on failure.
///
/// The coordinator drives progression through internal actor messages using
/// [ctx], ensuring state transitions remain serialized inside the actor's
/// mailbox without shared mutable state:
///
/// 1. Starts with [initialData] and runs each `SagaStep.action` in order,
///    passing the updated [TContext] from one step to the next.
/// 2. If all [steps] succeed (or if [steps] is empty), invokes [onResult] with
///    [SagaCompleted] and stops the actor.
/// 3. If any step throws or returns a failed [Future], halts forward execution
///    and runs `SagaStep.compensate` for every previously completed step in
///    reverse order (last completed first). Compensation errors are captured in
///    `SagaCompensated.compensationErrors` without aborting remaining rollbacks.
/// 4. Invokes [onResult] with [SagaCompensated] once rollback finishes and
///    stops the actor.
///
/// Executes the saga workflow once and automatically transitions to
/// `Behavior.stopped()` immediately after delivering the final [SagaResult]
/// to [onResult].
Behavior<Object?> createSagaBehavior<TContext>(
  ActorContext<Object?> ctx, {
  required TContext initialData,
  required List<SagaStep<TContext>> steps,
  required void Function(SagaResult<TContext> result) onResult,
}) {
  final machine = _SagaMachine<TContext>(
    ctx,
    initialData: initialData,
    steps: List<SagaStep<TContext>>.unmodifiable(steps),
    onResult: onResult,
  );

  ctx.onStop(machine.dispose);
  ctx.send(ctx.self, const _StartSaga());
  return Behavior<Object?>(
    (msg) {
      if (msg is _StartSaga) {
        return machine.start();
      }

      if (msg is _StepSucceeded<TContext>) {
        return machine.onStepSucceeded(msg);
      }

      if (msg is _StepFailed) {
        return machine.onStepFailed(msg);
      }

      if (msg is _StepCompensated) {
        return machine.onStepCompensated(msg);
      }

      return Behavior.unhandled();
    },
  );
}

/// Step [failedStep] failed with [error], and previously completed steps were
/// rolled back in reverse order.
final class SagaCompensated<TContext> extends SagaResult<TContext> {
  /// Name of the step whose forward action failed and triggered rollback.
  final String failedStep;

  /// Error or exception thrown by [failedStep].
  final Object error;

  /// Stack trace associated with [error].
  final StackTrace stackTrace;

  /// Latest accumulated context data available right before [failedStep]
  /// failed.
  final TContext lastData;

  /// Names of the previously completed steps that were successfully rolled
  /// back, ordered from most recent to oldest.
  final List<String> compensatedSteps;

  /// Errors thrown by individual compensation handlers during rollback, keyed
  /// by step name.
  ///
  /// Empty if all compensating actions succeeded without errors.
  final Map<String, Object> compensationErrors;

  /// Creates a [SagaCompensated] result describing the failed step, rollback
  /// result, and any errors encountered during compensation.
  const SagaCompensated({
    required this.failedStep,
    required this.error,
    required this.stackTrace,
    required this.lastData,
    this.compensatedSteps = const [],
    this.compensationErrors = const {},
  });
}

/// Result indicating that all saga steps completed successfully with the
/// final accumulated [data].
final class SagaCompleted<TContext> extends SagaResult<TContext> {
  /// Final context value returned by the last step in the saga, or the
  /// initial data if the saga contained no steps.
  final TContext data;

  /// Creates a [SagaCompleted] result holding the final [data].
  SagaCompleted(this.data);
}

/// Result returned when a Saga finishes execution, carrying either the final
/// accumulated context or details about the failure and rollback.
///
/// Exhaustively pattern-match on this sealed hierarchy to handle both
/// terminal results:
/// - [SagaCompleted]: All steps succeeded and produced the final [TContext].
/// - [SagaCompensated]: A step failed and previously completed steps were
///   rolled back in reverse order.
sealed class SagaResult<TContext> {
  /// Base constructor for [SagaResult] subtypes.
  const SagaResult();
}

/// Single step in a Saga, defining a forward [action] and an optional
/// rollback [compensate] handler.
final class SagaStep<TContext> {
  /// Human-readable identifier of this step used for logging, diagnostics,
  /// and failure reporting.
  final String name;

  /// Forward operation executed during saga progression.
  ///
  /// Receives the saga actor's `ctx` and current accumulated `data`, returning
  /// the updated context for subsequent steps. Throwing or returning a failed
  /// [Future] triggers compensation of previously completed steps in reverse
  /// order.
  final Future<TContext> Function(ActorContext<Object?> ctx, TContext data)
      action;

  /// Optional rollback operation invoked when this or a later step fails.
  ///
  /// Receives the saga actor's `ctx` and the `data` state produced when this
  /// step completed, undoing the side effects performed by [action].
  final Future<void> Function(ActorContext<Object?> ctx, TContext data)?
      compensate;

  /// Creates a [SagaStep] with a descriptive [name], a required forward
  /// [action], and an optional rollback [compensate] callback.
  SagaStep({
    required this.name,
    required this.action,
    this.compensate,
  });
}

final class _SagaMachine<TContext> {
  final ActorContext<Object?> ctx;
  final List<SagaStep<TContext>> steps;
  final void Function(SagaResult<TContext> result) onResult;
  TContext _currentData;
  final List<SagaStep<TContext>> _completedSteps = [];
  final List<String> _compensatedSteps = [];
  final Map<String, Object> _compensationErrors = {};
  String? _failedStepName;
  Object? _failureError;
  StackTrace? _failureStackTrace;
  List<SagaStep<TContext>> _pendingCompensations = const [];
  int _compensationCursor = 0;
  bool _disposed = false;

  _SagaMachine(
    this.ctx, {
    required TContext initialData,
    required this.steps,
    required this.onResult,
  }) : _currentData = initialData;

  void dispose() {
    _disposed = true;
  }

  Behavior<Object?> onStepCompensated(_StepCompensated msg) {
    if (_disposed) {
      return Behavior.stopped();
    }

    if (msg.error != null) {
      _compensationErrors[msg.stepName] = msg.error!;
    } else {
      _compensatedSteps.add(msg.stepName);
    }

    _compensationCursor++;
    return _launchNextCompensation();
  }

  Behavior<Object?> onStepFailed(_StepFailed msg) {
    if (_disposed) {
      return Behavior.stopped();
    }

    final failedName = steps[msg.stepIndex].name;
    ctx.logger.logError(
      'Saga',
      '${ctx.self} failed at step "$failedName"',
      tag: 'StepFailed',
      error: msg.error,
      stackTrace: msg.stackTrace,
    );

    _failedStepName = failedName;
    _failureError = msg.error;
    _failureStackTrace = msg.stackTrace;
    _pendingCompensations = _completedSteps.reversed
        .where((s) => s.compensate != null)
        .toList(growable: false);
    _compensationCursor = 0;

    return _launchNextCompensation();
  }

  Behavior<Object?> onStepSucceeded(_StepSucceeded<TContext> msg) {
    if (_disposed) {
      return Behavior.stopped();
    }

    _currentData = msg.nextData;
    _completedSteps.add(steps[msg.stepIndex]);
    return _launchStep(msg.stepIndex + 1);
  }

  Behavior<Object?> start() {
    return _launchStep(0);
  }

  Behavior<Object?> _launchNextCompensation() {
    if (_compensationCursor >= _pendingCompensations.length) {
      onResult(
        SagaCompensated<TContext>(
          failedStep: _failedStepName!,
          error: _failureError!,
          stackTrace: _failureStackTrace!,
          lastData: _currentData,
          compensatedSteps: List.unmodifiable(_compensatedSteps),
          compensationErrors: Map.unmodifiable(_compensationErrors),
        ),
      );

      return Behavior.stopped();
    }

    final step = _pendingCompensations[_compensationCursor];
    ctx.logger.logInfo(
      'Saga',
      '${ctx.self} compensating step "${step.name}".',
      tag: 'Compensation',
    );
    late final Future<void> future;
    try {
      future = step.compensate!(ctx, _currentData);
    } on Object catch (err, stackTrace) {
      ctx.logger.logError(
        'Saga',
        '${ctx.self} step "${step.name}" rollback threw synchronously.',
        tag: 'CompensationError',
        error: err,
        stackTrace: stackTrace,
      );

      ctx.send(ctx.self, _StepCompensated(step.name, error: err));
      return Behavior.same();
    }

    ctx.pipeToSelf<void>(
      future,
      onDone: (_) {
        return _StepCompensated(step.name);
      },
      onError: (err, stackTrace) {
        ctx.logger.logError(
          'Saga',
          '${ctx.self} step "${step.name}" rollback failed.',
          tag: 'CompensationError',
          error: err,
          stackTrace: stackTrace,
        );

        return _StepCompensated(step.name, error: err);
      },
    );

    return Behavior.same();
  }

  Behavior<Object?> _launchStep(int index) {
    if (index >= steps.length) {
      onResult(SagaCompleted<TContext>(_currentData));
      return Behavior.stopped();
    }

    final step = steps[index];
    ctx.logger.logInfo(
      'Saga',
      '${ctx.self} executing step ${index + 1}/${steps.length}: "${step.name}".',
      tag: 'Step',
    );

    late final Future<TContext> future;
    try {
      future = step.action(ctx, _currentData);
    } on Object catch (err, st) {
      ctx.send(ctx.self, _StepFailed(index, err, st));
      return Behavior.same();
    }

    ctx.pipeToSelf<TContext>(
      future,
      onDone: (nextData) {
        return _StepSucceeded<TContext>(index, nextData);
      },
      onError: (err, st) {
        return _StepFailed(index, err, st);
      },
    );

    return Behavior.same();
  }
}

final class _StartSaga {
  const _StartSaga();
}

final class _StepCompensated {
  final String stepName;
  final Object? error;

  _StepCompensated(this.stepName, {this.error});
}

final class _StepFailed {
  final int stepIndex;
  final Object error;
  final StackTrace stackTrace;

  _StepFailed(this.stepIndex, this.error, this.stackTrace);
}

final class _StepSucceeded<TContext> {
  final int stepIndex;
  final TContext nextData;

  _StepSucceeded(this.stepIndex, this.nextData);
}

/// Convenience extension on [ActorContext] for launching a child Saga from
/// inside an actor's [Behavior] without blocking its mailbox on a [Future].
extension ActorSagaContextExtension<Msg> on ActorContext<Msg> {
  /// Spawns a child Saga coordinator actor named [name] and sends its final
  /// [SagaResult] back to `self` mapped via [onResult].
  ///
  /// The child coordinator executes [steps] sequentially starting from
  /// [initialData], rolling back completed steps in reverse order if any step
  /// fails. Once the saga finishes (with either [SagaCompleted] or
  /// [SagaCompensated]), the result is converted using [onResult] and
  /// dispatched to the parent actor's mailbox before the child stops itself.
  ///
  /// Returns the [ActorRef] of the spawned child coordinator, allowing the
  /// parent to watch or stop it early if needed.
  ActorRef<Object?> startSaga<TContext>(
    String name, {
    required TContext initialData,
    required List<SagaStep<TContext>> steps,
    required Msg Function(SagaResult<TContext> result) onResult,
  }) {
    final parent = self;
    return spawn<Object?>(
      name,
      (ctx) {
        return createSagaBehavior<TContext>(
          ctx,
          initialData: initialData,
          steps: steps,
          onResult: (result) {
            ctx.send(parent, onResult(result));
          },
        );
      },
    );
  }
}

/// Convenience extension on [ActorSystem] for running a Saga from asynchronous
/// application code and awaiting its [SagaResult].
extension ActorSagaSystemExtension on ActorSystem {
  /// Spawns a temporary root Saga coordinator named [name], executes [steps]
  /// sequentially starting from [initialData], and completes with the final
  /// [SagaResult].
  ///
  /// Returns [SagaCompleted] if all steps succeed, or [SagaCompensated] if a
  /// step fails and previously completed steps are rolled back in reverse
  /// order.
  ///
  /// If [timeout] is non-null and the saga does not finish within the allotted
  /// duration, the coordinator is forcefully stopped and the returned [Future]
  /// completes with a [TimeoutException]. If the coordinator is terminated
  /// externally before producing a result, the [Future] completes with a
  /// [StateError].
  Future<SagaResult<TContext>> runSaga<TContext>(
    String name, {
    required TContext initialData,
    required List<SagaStep<TContext>> steps,
    Duration? timeout = const Duration(seconds: 30),
  }) {
    final completer = Completer<SagaResult<TContext>>();
    final sagaActor = spawn<Object?>(
      name,
      (ctx) {
        return createSagaBehavior<TContext>(
          ctx,
          initialData: initialData,
          steps: steps,
          onResult: (result) {
            if (!completer.isCompleted) {
              completer.complete(result);
            }
          },
        );
      },
    );

    onTerminated(sagaActor, (dead, reason) {
      if (!completer.isCompleted) {
        completer.completeError(
          StateError('Saga $dead terminated unexpectedly ($reason)'),
        );
      }
    });

    Timer? timer;
    if (timeout != null) {
      timer = scheduler.schedule(timeout, () {
        if (!completer.isCompleted) {
          completer.completeError(
            TimeoutException('Saga $name timed out after $timeout'),
          );

          stop(sagaActor);
        }
      });
    }

    return timer != null
        ? completer.future.whenComplete(timer.cancel)
        : completer.future;
  }
}
