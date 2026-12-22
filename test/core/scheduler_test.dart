import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:test/test.dart';

void main() {
  group('DefaultScheduler', () {
    test('executes callback after specified delay', () async {
      const scheduler = DefaultScheduler();
      final completer = Completer<void>();

      final timer = scheduler.schedule(
        const Duration(milliseconds: 10),
        completer.complete,
      );

      expect(timer.isActive, isTrue);
      await completer.future;
      expect(timer.isActive, isFalse);
    });

    test('cancel prevents pending callback from executing', () async {
      const scheduler = DefaultScheduler();
      var called = false;

      final timer = scheduler.schedule(
        const Duration(milliseconds: 20),
        () => called = true,
      );

      expect(timer.isActive, isTrue);
      timer.cancel();
      expect(timer.isActive, isFalse);

      await Future<void>.delayed(const Duration(milliseconds: 40));
      expect(called, isFalse);
    });
  });
}
