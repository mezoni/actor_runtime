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

    test('ctx.onStop throws StateError when actor is already stopped',
        () async {
      final system = ActorSystem();
      late ActorContext<int> capturedCtx;

      final actor = system.spawn<int>('stopped_ctx_test', (ctx) {
        capturedCtx = ctx;
        return Behavior((_) => Behavior.same());
      });

      system.stop(actor);
      await Future<void>.delayed(Duration.zero);

      expect(
        () => capturedCtx.onStop(() {}),
        throwsStateError,
      );
      system.terminateAll();
    });

    test(
        'ctx.onStop invokes callback once and disposers remain safe after stop',
        () async {
      final system = ActorSystem();
      var stopCount = 0;
      var removedCount = 0;
      late void Function() removeStop;

      final actor = system.spawn<int>('stop_once_test', (ctx) {
        removeStop = ctx.onStop(() => stopCount++);
        final removeEarly = ctx.onStop(() => removedCount++);
        removeEarly();
        removeEarly(); // Idempotent removal
        return Behavior((_) => Behavior.same());
      });

      system.stop(actor);
      system.stop(actor);
      await Future<void>.delayed(Duration.zero);

      expect(stopCount, 1);
      expect(removedCount, 0);
      expect(() => removeStop(), returnsNormally);
      system.terminateAll();
    });

    test('ctx.onStop throws StateError when actor is already stopped',
        () async {
      final system = ActorSystem();
      late ActorContext<int> capturedCtx;

      final actor = system.spawn<int>('stopped_ctx_test', (ctx) {
        capturedCtx = ctx;
        return Behavior((_) => Behavior.same());
      });

      system.stop(actor);
      await Future<void>.delayed(Duration.zero);

      expect(
        () => capturedCtx.onStop(() {}),
        throwsStateError,
      );
      system.terminateAll();
    });

    test(
        'ctx.onStop listeners run in order on stop and support re-entrant removal',
        () async {
      final system = ActorSystem();
      final events = <String>[];

      final actor = system.spawn<int>('stop_order_test', (ctx) {
        late final void Function() removeSecondStop;
        ctx.onStop(() {
          events.add('onStop1');
          removeSecondStop();
        });
        removeSecondStop = ctx.onStop(() => events.add('onStop2'));

        return Behavior((_) => Behavior.same());
      });

      system.stop(actor);
      await Future<void>.delayed(Duration.zero);

      expect(events, ['onStop1']);
      system.terminateAll();
    });

    test(
        'ctx.onStop invokes callback once and disposers remain safe after stop',
        () async {
      final system = ActorSystem();
      var stopCount = 0;
      late void Function() removeStop;

      final actor = system.spawn<int>('stop_once_test', (ctx) {
        removeStop = ctx.onStop(() => stopCount++);
        return Behavior((_) => Behavior.same());
      });

      system.stop(actor);
      system.stop(actor);
      await Future<void>.delayed(Duration.zero);

      expect(stopCount, 1);
      expect(() => removeStop(), returnsNormally);
      system.terminateAll();
    });
  });
}
