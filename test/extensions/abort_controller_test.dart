import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:test/test.dart';

final class _CustomCancelException implements Exception {
  final String code;

  const _CustomCancelException(this.code);
}

void main() {
  group('AbortController & AbortSignal', () {
    test('starts in non-aborted state and does not throw on throwIfAborted()',
        () {
      final controller = AbortController();

      expect(controller.signal.isAborted, isFalse);
      expect(controller.signal.throwIfAborted, returnsNormally);
    });

    test('abort() transitions signal and throws default AbortException', () {
      final controller = AbortController();

      controller.abort();

      expect(controller.signal.isAborted, isTrue);
      expect(
        controller.signal.throwIfAborted,
        throwsA(
          isA<AbortException>().having(
            (e) => e.toString(),
            'toString',
            'AbortException',
          ),
        ),
      );
    });

    test(
        'abort() preserves custom Exception and formats AbortException message',
        () {
      final defaultController = AbortController();
      defaultController.abort(const AbortException('timeout reached'));

      expect(
        defaultController.signal.throwIfAborted,
        throwsA(
          isA<AbortException>().having(
            (e) => e.toString(),
            'toString',
            'AbortException: timeout reached',
          ),
        ),
      );

      final customController = AbortController();
      customController.abort(const _CustomCancelException('E_CANCEL'));

      expect(
        customController.signal.throwIfAborted,
        throwsA(
          isA<_CustomCancelException>()
              .having((e) => e.code, 'code', 'E_CANCEL'),
        ),
      );
    });

    test(
        'notifies registered listeners once in order and ignores subsequent aborts',
        () {
      final controller = AbortController();
      final calls = <String>[];

      controller.signal.listen((e) => calls.add('first'));
      controller.signal.listen((e) => calls.add('second'));

      controller.abort();
      controller.abort();

      expect(calls, ['first', 'second']);
    });

    test('disposer unregisters listener before abort occurs', () {
      final controller = AbortController();
      var called = false;

      final dispose = controller.signal.listen((e) => called = true);
      dispose();

      controller.abort();

      expect(called, isFalse);
    });

    test('listen() invokes callback synchronously if signal is already aborted',
        () {
      final controller = AbortController();
      controller.abort();

      var invokedImmediately = false;
      final dispose =
          controller.signal.listen((e) => invokedImmediately = true);

      expect(invokedImmediately, isTrue);
      expect(dispose, returnsNormally);
    });

    test('propagates exception thrown by a listener', () {
      final controller = AbortController();
      controller.signal.listen((e) => throw StateError('listener bug'));

      expect(controller.abort, throwsStateError);
      expect(controller.signal.isAborted, isTrue);
    });
  });
}
