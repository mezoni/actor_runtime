import 'dart:async';

import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/invoke.dart';
import 'package:test/test.dart';

void main() {
  late ActorTestKit kit;

  setUp(() {
    kit = ActorTestKit();
  });

  tearDown(() {
    kit.disposeAndVerify();
  });

  group('Invoke', () {
    test('completes with result via onDone and passes argument to fn',
        () async {
      final controller = AbortController();
      String? doneResult;
      Object? caughtError;
      var timedOut = false;

      Invoke<int, String>(
        arg: 21,
        fn: (signal, value) async {
          expect(signal.isAborted, isFalse);
          return 'answer:${value * 2}';
        },
        signal: controller.signal,
        schedule: kit.system.scheduler.schedule,
        onDone: (res) => doneResult = res,
        onError: (err, _) => caughtError = err,
        onTimeout: () => timedOut = true,
      );

      await Future<void>.delayed(Duration.zero);

      expect(doneResult, 'answer:42');
      expect(caughtError, isNull);
      expect(timedOut, isFalse);
    });

    test('forwards failure to onError when fn throws', () async {
      final controller = AbortController();
      String? doneResult;
      Object? caughtError;
      StackTrace? caughtStack;

      Invoke<String, String>(
        arg: 'bad_input',
        fn: (_, arg) async {
          throw StateError('failed for $arg');
        },
        signal: controller.signal,
        schedule: kit.system.scheduler.schedule,
        onDone: (res) => doneResult = res,
        onError: (err, st) {
          caughtError = err;
          caughtStack = st;
        },
      );

      await Future<void>.delayed(Duration.zero);

      expect(doneResult, isNull);
      expect(caughtError, isA<StateError>());
      expect(caughtStack, isNotNull);
    });

    test('does not invoke fn if parent signal is already aborted', () async {
      final controller = AbortController()..abort();
      var fnCalled = false;
      var doneCalled = false;
      var errorCalled = false;

      Invoke<int, int>(
        arg: 1,
        fn: (_, value) async {
          fnCalled = true;
          return value;
        },
        signal: controller.signal,
        schedule: kit.system.scheduler.schedule,
        onDone: (_) => doneCalled = true,
        onError: (_, __) => errorCalled = true,
      );

      await Future<void>.delayed(Duration.zero);

      expect(fnCalled, isFalse);
      expect(doneCalled, isFalse);
      expect(errorCalled, isFalse);
    });

    test('aborts inner signal and suppresses late onDone when parent aborts',
        () async {
      final controller = AbortController();
      final completer = Completer<String>();
      var innerAborted = false;
      var doneCalled = false;

      Invoke<void, String>(
        arg: null,
        fn: (signal, _) {
          signal.listen((_) => innerAborted = true);
          return completer.future;
        },
        signal: controller.signal,
        schedule: kit.system.scheduler.schedule,
        onDone: (_) => doneCalled = true,
      );

      controller.abort();
      expect(innerAborted, isTrue);

      completer.complete('late_value');
      await Future<void>.delayed(Duration.zero);

      expect(doneCalled, isFalse);
    });

    test('aborts inner signal with TimeoutException and calls onTimeout',
        () async {
      final parentController = AbortController();
      final completer = Completer<String>();
      Exception? abortReason;
      var timeoutCalled = false;
      var doneCalled = false;
      var errorCalled = false;

      Invoke<void, String>(
        name: 'fetchProfile',
        arg: null,
        fn: (signal, _) {
          signal.listen((ex) => abortReason = ex);
          return completer.future;
        },
        signal: parentController.signal,
        timeout: const Duration(milliseconds: 50),
        schedule: kit.system.scheduler.schedule,
        onDone: (_) => doneCalled = true,
        onError: (_, __) => errorCalled = true,
        onTimeout: () => timeoutCalled = true,
      );

      kit.advanceTime(const Duration(milliseconds: 50));

      expect(timeoutCalled, isTrue);
      expect(abortReason, isA<TimeoutException>());
      expect(
        (abortReason as TimeoutException).message,
        'Invocation "fetchProfile" timed out',
      );
      expect(parentController.signal.isAborted, isFalse);

      // Late completion or error after timeout must be ignored
      completer.complete('too_late');
      await Future<void>.delayed(Duration.zero);

      expect(doneCalled, isFalse);
      expect(errorCalled, isFalse);
    });

    test('cancels timeout timer when fn completes before deadline', () async {
      final controller = AbortController();
      final completer = Completer<String>();
      var doneResult = '';
      var timeoutCalled = false;
      var innerAborted = false;

      Invoke<void, String>(
        arg: null,
        fn: (signal, _) {
          signal.listen((_) => innerAborted = true);
          return completer.future;
        },
        signal: controller.signal,
        timeout: const Duration(milliseconds: 100),
        schedule: kit.system.scheduler.schedule,
        onDone: (res) => doneResult = res,
        onTimeout: () => timeoutCalled = true,
      );

      completer.complete('on_time');
      await Future<void>.delayed(Duration.zero);

      expect(doneResult, 'on_time');

      // Advance past original timeout; timer must have been cancelled
      kit.advanceTime(const Duration(milliseconds: 150));

      expect(timeoutCalled, isFalse);
      expect(innerAborted, isFalse);
    });

    test('throws ArgumentError when timeout is provided without onTimeout', () {
      final controller = AbortController();

      expect(
        () => Invoke<void, void>(
          arg: null,
          fn: (_, __) async {},
          signal: controller.signal,
          timeout: const Duration(milliseconds: 10),
          schedule: kit.system.scheduler.schedule,
        ),
        throwsArgumentError,
      );
    });
  });
}
