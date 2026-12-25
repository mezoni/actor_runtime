import 'dart:async';

import '../actors.dart';

/// Creates a short-lived coordinator [Behavior] executing [steps] sequentially
/// with actor-driven reverse-order compensation upon failure.
///
/// Invokes [onResult] right before the coordinator stops.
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
    onStop: machine.dispose,
  );
}

/// Step [failedStep] failed with [error], and previously completed steps were
/// rolled back in reverse order.
final class SagaCompensated<TContext> extends SagaResult<TContext> {
  final String failedStep;
  final Object error;
  final StackTrace stackTrace;
  final TContext lastData;
  final List<String> compensatedSteps;
  final Map<String, Object> compensationErrors;

  const SagaCompensated({
    required this.failedStep,
    required this.error,
    required this.stackTrace,
    required this.lastData,
    this.compensatedSteps = const [],
    this.compensationErrors = const {},
  });
}

/// All steps completed successfully with final [data].
final class SagaCompleted<TContext> extends SagaResult<TContext> {
  final TContext data;

  SagaCompleted(this.data);
}

/// Outcome returned when a Saga finishes execution.
sealed class SagaResult<TContext> {
  const SagaResult();
}

/// Single step in a Saga, pairing a forward [action] with an optional
/// rollback [compensate] handler.
final class SagaStep<TContext> {
  /// Human-readable identifier of this step used for logging, diagnostics,
  /// and failure reporting.
  final String name;

  /// Forward operation executed during saga progression.
  ///
  /// Receives the saga actor's [ctx] and current accumulated [data], returning
  /// the updated context for subsequent steps. Throwing or returning a failed
  /// [Future] triggers compensation of previously completed steps in reverse
  /// order.
  final Future<TContext> Function(ActorContext<Object?> ctx, TContext data)
      action;

  /// Optional rollback operation invoked when this or a later step fails.
  ///
  /// Receives the saga actor's [ctx] and the [data] state produced when this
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
    ctx.system.log(
      '[Saga] ${ctx.self} failed at step "$failedName": ${msg.error}',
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
    ctx.system.log('[Saga] ${ctx.self} compensating step "${step.name}"');
    late final Future<void> future;
    try {
      future = step.compensate!(ctx, _currentData);
    } catch (err) {
      ctx.system.log(
        '[SagaCompensationError] Step "${step.name}" rollback threw synchronously: $err',
      );

      ctx.send(ctx.self, _StepCompensated(step.name, error: err));
      return Behavior.same();
    }

    ctx.pipeToSelf<void>(
      future,
      onSuccess: (_) {
        return _StepCompensated(step.name);
      },
      onError: (err, _) {
        ctx.system.log(
          '[SagaCompensationError] Step "${step.name}" rollback failed: $err',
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
    ctx.system.log(
      '[Saga] ${ctx.self} executing step ${index + 1}/${steps.length}: "${step.name}"',
    );

    late final Future<TContext> future;
    try {
      future = step.action(ctx, _currentData);
    } catch (err, st) {
      ctx.send(ctx.self, _StepFailed(index, err, st));
      return Behavior.same();
    }

    ctx.pipeToSelf<TContext>(
      future,
      onSuccess: (nextData) {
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

/// Ergonomic extension on [ActorContext] to spawn a child Saga from inside
/// an actor [Behavior] without blocking on a [Future].
extension ActorSagaContextExtension<ParentMsg> on ActorContext<ParentMsg> {
  /// Spawns a child Saga coordinator and delivers its [SagaResult] back to
  /// `self` mapped via [onResult].
  ActorRef<Object?> startSaga<TContext>(
    String name, {
    required TContext initialData,
    required List<SagaStep<TContext>> steps,
    required ParentMsg Function(SagaResult<TContext> result) onResult,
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

/// Ergonomic extension on [ActorSystem] to run a Saga and await its [SagaResult].
extension ActorSagaSystemExtension on ActorSystem {
  /// Spawns and executes a multi-step Saga with automatic rollback compensation.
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
