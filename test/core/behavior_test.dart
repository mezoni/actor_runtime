import 'package:actor_runtime/actors.dart';
import 'package:test/test.dart';

void main() {
  group('Behavior', () {
    test('control directives expose expected kinds and isStopped flag', () {
      final same = Behavior.same();
      final ignored = Behavior.ignored();
      final unhandled = Behavior.unhandled();
      final stopped = Behavior.stopped();

      expect(same.kind, BehaviorKind.same);
      expect(same.isStopped, isFalse);

      expect(ignored.kind, BehaviorKind.ignored);
      expect(ignored.isStopped, isFalse);

      expect(unhandled.kind, BehaviorKind.unhandled);
      expect(unhandled.isStopped, isFalse);

      expect(stopped.kind, BehaviorKind.stopped);
      expect(stopped.isStopped, isTrue);
    });

    test('control directives return singleton instances', () {
      expect(identical(Behavior.same(), Behavior.same()), isTrue);
      expect(identical(Behavior.ignored(), Behavior.ignored()), isTrue);
      expect(identical(Behavior.unhandled(), Behavior.unhandled()), isTrue);
      expect(identical(Behavior.stopped(), Behavior.stopped()), isTrue);
    });

    test('invoke and invokeDynamic evaluate message handler', () {
      final behavior = Behavior<int>((msg) {
        return msg > 0 ? Behavior.same() : Behavior.stopped();
      });

      expect(behavior.kind, BehaviorKind.active);
      expect(behavior.invoke(5).kind, BehaviorKind.same);
      expect(behavior.invokeDynamic(0).kind, BehaviorKind.stopped);
    });

    test('invokeDynamic throws TypeError on incompatible message type', () {
      final behavior = Behavior<int>((_) => Behavior.same());

      expect(
        () => behavior.invokeDynamic('wrong_type'),
        throwsA(isA<TypeError>()),
      );
    });

    test('Behavior.exit invokes onExit at most once', () {
      var exitCount = 0;
      final behavior = Behavior<int>(
        (_) => Behavior.same(),
        onExit: () => exitCount++,
      );

      Behavior.exit(behavior);
      Behavior.exit(behavior);

      expect(exitCount, 1);
    });

    test('Behavior.stop invokes onStop at most once', () {
      var stopCount = 0;
      final behavior = Behavior<int>(
        (_) => Behavior.same(),
        onStop: () => stopCount++,
      );

      Behavior.stop(behavior);
      Behavior.stop(behavior);

      expect(stopCount, 1);
    });

    test('Behavior.exit and Behavior.stop are safe on directives without hooks',
        () {
      final directive = Behavior.stopped();

      expect(() {
        Behavior.exit(directive);
        Behavior.stop(directive);
      }, returnsNormally);
    });
  });
}
