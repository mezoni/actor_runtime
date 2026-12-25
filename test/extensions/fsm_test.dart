import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';

import 'package:actor_runtime/extensions/observable.dart';
import 'package:actor_runtime/extensions/fsm.dart';
import 'package:actor_runtime/extensions/fsm_behavior_logic.dart';

import 'package:test/test.dart';

enum _TestState { idle, loading, ready, failed }

final class _StartParallelLoad extends _TestMsg {
  final Completer<String> fastTask;
  final Completer<String> slowTask;
  final Duration fastTimeout;
  final Duration slowTimeout;

  _StartParallelLoad({
    required this.fastTask,
    required this.slowTask,
    required this.fastTimeout,
    required this.slowTimeout,
  });
}

final class _StartLoad extends _TestMsg {
  final bool shouldFailInAction;
  final Completer<String>? externalTask;
  final bool ignoreErrors;
  final Duration? timeout;
  final bool omitOnTimeout;

  _StartLoad({
    this.shouldFailInAction = false,
    this.externalTask,
    this.ignoreErrors = false,
    this.timeout,
    this.omitOnTimeout = false,
  });
}

final class _TestData {
  final MutableObservable<String> status = MutableObservable<String>('empty');

  void dispose() {
    status.dispose();
  }
}

sealed class _TestMsg {}

final class _LoadSucceeded extends _TestMsg {
  final String payload;

  _LoadSucceeded(this.payload);
}

final class _LoadFailed extends _TestMsg {
  final String reason;

  _LoadFailed(this.reason);
}

final class _CancelLoad extends _TestMsg {}

final class _StopMachine extends _TestMsg {}

final class _InvalidDirectInvoke extends _TestMsg {}

final class _RecursiveSwitch extends _TestMsg {}

final class _TestFsmLogic
    extends FsmBehaviorLogic<_TestMsg, _TestData, _TestState> {
  final List<String> lifecycleTrace;
  final List<AbortSignal> observedSignals = [];
  final _TestData _data = _TestData();

  _TestFsmLogic({
    required super.context,
    required this.lifecycleTrace,
  }) : super(initialState: _TestState.idle);

  @override
  _TestData get data => _data;

  @override
  void onStop() {
    lifecycleTrace.add('fsm:onStop');
    _data.dispose();
  }

  @override
  Behavior<_TestMsg> process(_TestMsg message) {
    switch (message) {
      case _StartLoad(
          :final shouldFailInAction,
          :final externalTask,
          :final ignoreErrors,
          :final timeout,
          :final omitOnTimeout,
        ):
        switchState(
          _TestState.loading,
          entry: () {
            lifecycleTrace.add('loading:entry');
            _data.status.value = 'loading...';
          },
          action: () {
            lifecycleTrace.add('loading:action');
            if (shouldFailInAction) {
              throw StateError('action crashed');
            }

            invoke<String>(
              (signal) {
                observedSignals.add(signal);
                if (externalTask != null) {
                  signal.listen((e) {
                    lifecycleTrace.add('loading:invokeAborted');
                  });
                  return externalTask.future;
                }

                final completer = Completer<String>();
                signal.listen((e) {
                  lifecycleTrace.add('loading:invokeAborted');
                  if (!completer.isCompleted) {
                    completer.completeError(const AbortException());
                  }
                });
                return completer.future;
              },
              timeout: timeout,
              onDone: (value) {
                lifecycleTrace.add('loading:onDone');
                sendToSelf(_LoadSucceeded(value));
              },
              onError: ignoreErrors
                  ? null
                  : (error, _) {
                      lifecycleTrace.add('loading:onError');
                      sendToSelf(_LoadFailed(error.toString()));
                    },
              onTimeout: (timeout == null || omitOnTimeout)
                  ? null
                  : () {
                      lifecycleTrace.add('loading:onTimeout');
                      sendToSelf(_LoadFailed('timeout'));
                    },
            );
          },
          exit: () {
            lifecycleTrace.add('loading:exit');
          },
        );
        return Behavior.same();

      case _LoadSucceeded(:final payload):
        switchState(
          _TestState.ready,
          entry: () {
            lifecycleTrace.add('ready:entry');
            _data.status.value = payload;
          },
          exit: () {
            lifecycleTrace.add('ready:exit');
          },
        );
        return Behavior.same();

      case _LoadFailed(:final reason):
        switchState(
          _TestState.failed,
          entry: () {
            lifecycleTrace.add('failed:entry');
            _data.status.value = reason;
          },
        );
        return Behavior.same();

      case _CancelLoad():
        switchState(
          _TestState.idle,
          entry: () {
            lifecycleTrace.add('idle:entry');
            _data.status.value = 'cancelled';
          },
        );
        return Behavior.same();

      case _StopMachine():
        return Behavior.stopped();

      case _InvalidDirectInvoke():
        invoke<void>((_) async {});
        return Behavior.same();

      case _RecursiveSwitch():
        switchState(
          _TestState.ready,
          entry: () {
            switchState(_TestState.idle);
          },
        );
        return Behavior.same();

      case _StartParallelLoad(
          :final fastTask,
          :final slowTask,
          :final fastTimeout,
          :final slowTimeout,
        ):
        switchState(
          _TestState.loading,
          entry: () => lifecycleTrace.add('loading:entry'),
          action: () {
            invoke<String>(
              (signal) {
                signal.listen((_) => lifecycleTrace.add('slow:aborted'));
                return slowTask.future;
              },
              timeout: slowTimeout,
              onDone: (_) => lifecycleTrace.add('slow:onDone'),
              onTimeout: () => lifecycleTrace.add('slow:onTimeout'),
            );

            invoke<String>(
              (signal) {
                signal.listen((_) => lifecycleTrace.add('fast:aborted'));
                return fastTask.future;
              },
              timeout: fastTimeout,
              onDone: (value) {
                lifecycleTrace.add('fast:onDone');
                sendToSelf(_LoadSucceeded(value));
              },
              onTimeout: () => lifecycleTrace.add('fast:onTimeout'),
            );
          },
          exit: () => lifecycleTrace.add('loading:exit'),
        );
        return Behavior.same();
    }
  }
}

void main() {
  group('Fsm & FsmBehaviorLogic', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    test(
        'exposes initial state and data and notifies state listeners synchronously',
        () async {
      final trace = <String>[];
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'test_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: trace),
      );

      expect(fsm.state.value, _TestState.idle);
      expect(fsm.data.status.value, 'empty');

      final emittedStates = <_TestState>[];
      final emittedStatuses = <String>[];
      var lazyStreamDone = false;

      fsm.state.listen(emittedStates.add);
      fsm.data.status.listen(emittedStatuses.add);
      fsm.state.stream.listen(null, onDone: () => lazyStreamDone = true);

      fsm.send(_StartLoad());
      kit.flush();

      expect(fsm.state.value, _TestState.loading);
      expect(fsm.data.status.value, 'loading...');
      expect(emittedStates, [_TestState.loading]);
      expect(emittedStatuses, ['loading...']);

      fsm.send(_LoadSucceeded('result_42'));
      kit.flush();

      expect(fsm.state.value, _TestState.ready);
      expect(fsm.data.status.value, 'result_42');
      expect(emittedStates, [_TestState.loading, _TestState.ready]);
      expect(emittedStatuses, ['loading...', 'result_42']);

      fsm.stop();
      await Future<void>.delayed(Duration.zero);

      expect(lazyStreamDone, isTrue);
    });

    test('invokes onDone when invocation succeeds in active state', () async {
      final trace = <String>[];
      final task = Completer<String>();
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'done_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: trace),
      );

      fsm.send(_StartLoad(externalTask: task));
      kit.flush();

      task.complete('fetched_payload');
      await Future<void>.delayed(Duration.zero);
      kit.flush();

      expect(fsm.state.value, _TestState.ready);
      expect(fsm.data.status.value, 'fetched_payload');
      expect(trace, [
        'loading:entry',
        'loading:action',
        'loading:onDone',
        'loading:invokeAborted',
        'loading:exit',
        'ready:entry',
      ]);
    });

    test('invokes onError when invocation fails in active state', () async {
      final trace = <String>[];
      final task = Completer<String>();
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'error_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: trace),
      );

      fsm.send(_StartLoad(externalTask: task));
      kit.flush();

      task.completeError(const FormatException('bad response'));
      await Future<void>.delayed(Duration.zero);
      kit.flush();

      expect(fsm.state.value, _TestState.failed);
      expect(fsm.data.status.value, contains('FormatException: bad response'));
      expect(trace, [
        'loading:entry',
        'loading:action',
        'loading:onError',
        'loading:invokeAborted',
        'loading:exit',
        'failed:entry',
      ]);
    });

    test('silently ignores error when onError is omitted', () async {
      final trace = <String>[];
      final task = Completer<String>();
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'silent_error_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: trace),
      );

      fsm.send(_StartLoad(externalTask: task, ignoreErrors: true));
      kit.flush();

      task.completeError(StateError('ignored failure'));
      await Future<void>.delayed(Duration.zero);
      kit.flush();

      expect(fsm.state.value, _TestState.loading);
      expect(trace, [
        'loading:entry',
        'loading:action',
      ]);
    });

    test('suppresses late onDone and onError after state has transitioned',
        () async {
      final trace = <String>[];
      final task1 = Completer<String>();
      final task2 = Completer<String>();
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'stale_callbacks_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: trace),
      );

      // Start first load, then cancel before task1 completes.
      fsm.send(_StartLoad(externalTask: task1));
      kit.flush();
      fsm.send(_CancelLoad());
      kit.flush();

      task1.complete('stale_result');
      await Future<void>.delayed(Duration.zero);
      kit.flush();

      expect(fsm.state.value, _TestState.idle);
      expect(trace, isNot(contains('loading:onDone')));

      // Start second load, cancel before task2 fails.
      trace.clear();
      fsm.send(_StartLoad(externalTask: task2));
      kit.flush();
      fsm.send(_CancelLoad());
      kit.flush();

      task2.completeError(StateError('stale_error'));
      await Future<void>.delayed(Duration.zero);
      kit.flush();

      expect(fsm.state.value, _TestState.idle);
      expect(trace, isNot(contains('loading:onError')));
    });

    test(
        'executes transition lifecycle in exact order and aborts state invocations',
        () {
      final trace = <String>[];
      late _TestFsmLogic logic;

      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'order_fsm',
        (ctx) {
          logic = _TestFsmLogic(context: ctx, lifecycleTrace: trace);
          return logic;
        },
      );
      fsm.send(_StartLoad());
      kit.flush();
      expect(logic.observedSignals.single.isAborted, isFalse);
      expect(trace, [
        'loading:entry',
        'loading:action',
      ]);
// Transitioning to ready must abort active invocations first, then call exit, then entry.
      trace.clear();
      fsm.send(_LoadSucceeded('ok'));
      kit.flush();
      expect(logic.observedSignals.single.isAborted, isTrue);
      expect(trace, [
        'loading:invokeAborted',
        'loading:exit',
        'ready:entry',
      ]);
// Stopping the FSM runs current state's exit hook before onStop().
      trace.clear();
      fsm.send(_StopMachine());
      kit.flush();
      expect(trace, [
        'ready:exit',
        'fsm:onStop',
      ]);
    });
    test('throws StateError when invoke() is called outside switchState action',
        () {
      final probe = kit.createProbe<_TestMsg>('watcher');
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'bad_invoke_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: []),
      );
      probe.watch(fsm.actor);
      kit.flush();
      fsm.send(_InvalidDirectInvoke());
      kit.flush();
      final reason = probe.expectTerminated(fsm.actor);
      expect(
        reason,
        isA<Crashed>().having((r) => r.error, 'error', isStateError),
      );
    });
    test('throws StateError on recursive switchState() calls', () {
      final probe = kit.createProbe<_TestMsg>('watcher');
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'recursive_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: []),
      );
      probe.watch(fsm.actor);
      kit.flush();
      fsm.send(_RecursiveSwitch());
      kit.flush();
      final reason = probe.expectTerminated(fsm.actor);
      expect(
        reason,
        isA<Crashed>().having((r) => r.error, 'error', isStateError),
      );
    });
    test('throws StateError when switchState is called outside process', () {
      late _TestFsmLogic logic;
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'external_call_fsm',
        (ctx) {
          logic = _TestFsmLogic(context: ctx, lifecycleTrace: []);
          return logic;
        },
      );
      expect(() => logic.switchState(_TestState.ready), throwsStateError);
      fsm.stop();
      expect(() => logic.switchState(_TestState.ready), throwsStateError);
    });
    test(
        'runs registered exit hook and disposes state observable if action throws',
        () async {
      final trace = <String>[];
      final probe = kit.createProbe<_TestMsg>('watcher');
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'crashing_action_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: trace),
      );
      var stateStreamClosed = false;
      fsm.state.stream.listen(null, onDone: () => stateStreamClosed = true);
      probe.watch(fsm.actor);
      kit.flush();
      fsm.send(_StartLoad(shouldFailInAction: true));
      kit.flush();
      await Future<void>.delayed(Duration.zero);
      final reason = probe.expectTerminated(fsm.actor);
      expect(
        reason,
        isA<Crashed>().having((r) => r.error, 'error', isStateError),
      );
      expect(trace, [
        'loading:entry',
        'loading:action',
        'loading:exit',
        'fsm:onStop',
      ]);
      expect(stateStreamClosed, isTrue);
    });

    test('invokes onTimeout, aborts signal, and ignores late completion',
        () async {
      final trace = <String>[];
      final task = Completer<String>();
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'timeout_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: trace),
      );

      fsm.send(_StartLoad(
        externalTask: task,
        timeout: const Duration(milliseconds: 30),
      ));
      kit.flush();

      // Wait for the timeout timer to fire
      kit.advanceTime(const Duration(milliseconds: 50));
      kit.flush();

      expect(fsm.state.value, _TestState.failed);
      expect(fsm.data.status.value, 'timeout');
      expect(trace, [
        'loading:entry',
        'loading:action',
        'loading:invokeAborted',
        'loading:onTimeout',
        'loading:exit',
        'failed:entry',
      ]);

      // Late completion after timeout must be ignored
      task.complete('late payload');
      await Future<void>.delayed(Duration.zero);
      kit.flush();

      expect(fsm.state.value, _TestState.failed);
      expect(trace, [
        'loading:entry',
        'loading:action',
        'loading:invokeAborted',
        'loading:onTimeout',
        'loading:exit',
        'failed:entry',
      ]);
    });

    test('cancels timeout timer when invocation completes in time', () async {
      final trace = <String>[];
      final task = Completer<String>();
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'in_time_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: trace),
      );

      fsm.send(_StartLoad(
        externalTask: task,
        timeout: const Duration(milliseconds: 50),
      ));
      kit.flush();

      // Complete task before the 50ms timeout
      task.complete('fast payload');
      await Future<void>.delayed(Duration.zero);
      kit.flush();

      expect(fsm.state.value, _TestState.ready);
      expect(fsm.data.status.value, 'fast payload');

      // Wait past the original timeout; onTimeout must not fire
      kit.advanceTime(const Duration(milliseconds: 70));
      kit.flush();

      expect(fsm.state.value, _TestState.ready);
      expect(trace, [
        'loading:entry',
        'loading:action',
        'loading:onDone',
        'loading:invokeAborted',
        'loading:exit',
        'ready:entry',
      ]);
    });

    test('cancels timeout timer when state exits manually before timeout',
        () async {
      final trace = <String>[];
      final task = Completer<String>();
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'cancel_before_timeout_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: trace),
      );

      fsm.send(_StartLoad(
        externalTask: task,
        timeout: const Duration(milliseconds: 50),
      ));
      kit.flush();

      // Cancel loading manually before timeout
      fsm.send(_CancelLoad());
      kit.flush();

      expect(fsm.state.value, _TestState.idle);

      // Wait past the original timeout; timer must have been canceled on exit
      kit.advanceTime(const Duration(milliseconds: 70));
      kit.flush();

      expect(fsm.state.value, _TestState.idle);
      expect(trace, [
        'loading:entry',
        'loading:action',
        'loading:invokeAborted',
        'loading:exit',
        'idle:entry',
      ]);
    });

    test('throws ArgumentError when timeout is specified without onTimeout',
        () {
      final probe = kit.createProbe<_TestMsg>('watcher');
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'invalid_timeout_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: []),
      );

      probe.watch(fsm.actor);
      kit.flush();

      fsm.send(_StartLoad(
        timeout: const Duration(milliseconds: 50),
        omitOnTimeout: true,
      ));
      kit.flush();

      final reason = probe.expectTerminated(fsm.actor);
      expect(
        reason,
        isA<Crashed>().having((r) => r.error, 'error', isArgumentError),
      );
    });

    test('handles multiple parallel invocations with independent timeouts',
        () async {
      final trace = <String>[];
      final slowTask = Completer<String>();
      final fastTask = Completer<String>();
      final fsm = Fsm.spawn<_TestMsg, _TestData, _TestState>(
        kit.system,
        'parallel_timeout_fsm',
        (ctx) => _TestFsmLogic(context: ctx, lifecycleTrace: trace),
      );

      fsm.send(_StartParallelLoad(
        slowTask: slowTask,
        fastTask: fastTask,
        slowTimeout: const Duration(milliseconds: 30),
        fastTimeout: const Duration(milliseconds: 120),
      ));
      kit.flush();

      // Wait for slowTask to time out (30ms), while fastTask (120ms) is still active
      kit.advanceTime(const Duration(milliseconds: 50));
      kit.flush();

      expect(fsm.state.value, _TestState.loading);
      expect(trace, [
        'loading:entry',
        'slow:aborted',
        'slow:onTimeout',
      ]);

      // Complete fastTask before its 120ms timeout
      fastTask.complete('parallel_ok');
      await Future<void>.delayed(Duration.zero);
      kit.flush();

      expect(fsm.state.value, _TestState.ready);
      expect(fsm.data.status.value, 'parallel_ok');
      expect(trace, [
        'loading:entry',
        'slow:aborted',
        'slow:onTimeout',
        'fast:onDone',
        'fast:aborted',
        'loading:exit',
        'ready:entry',
      ]);
    });
  });
}
