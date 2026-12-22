import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:test/test.dart';

void main() {
  group('ActorSystem DeathWatch', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    test('delivers mapped ActorTerminated message when watched target stops',
        () {
      final probe = kit.createProbe<String>('notifications');

      final target = kit.system.spawn<String>(
        'target',
        (_) => Behavior((_) => Behavior.same()),
      );

      kit.system.spawn<String>('watcher', (ctx) {
        ctx.watch<String>(
          target: target,
          onTerminated: (t) => 'dead:${t.ref.name}:${t.reason.runtimeType}',
        );
        return Behavior((msg) {
          ctx.send(probe.ref, msg);
          return Behavior.same();
        });
      });

      kit.system.stop(target);
      kit.flush();

      expect(
        probe.expectMessage<String>(),
        'dead:target:ForcefullyStopped',
      );
    });

    test('throws ArgumentError when an actor attempts to watch itself', () {
      expect(
        () => kit.system.spawn<String>('self_watcher', (ctx) {
          ctx.watch<String>(
            target: ctx.self,
            onTerminated: (_) => 'never',
          );
          return Behavior((_) => Behavior.same());
        }),
        throwsArgumentError,
      );

      expect(kit.system.activeActorCount, 0);
    });

    test('cancels subscription when returned disposer is invoked', () {
      final probe = kit.createProbe<String>('notifications');
      late void Function() unwatch;

      final target = kit.system.spawn<String>(
        'target',
        (_) => Behavior((_) => Behavior.same()),
      );

      kit.system.spawn<String>('watcher', (ctx) {
        unwatch = ctx.watch<String>(
          target: target,
          onTerminated: (_) => 'should_not_arrive',
        );
        return Behavior((msg) {
          ctx.send(probe.ref, msg);
          return Behavior.same();
        });
      });

      unwatch();
      kit.system.stop(target);
      kit.flush();

      probe.expectNoMessage();
    });

    test('purges outbound subscriptions automatically when watcher stops first',
        () {
      var callbackInvoked = false;

      final target = kit.system.spawn<String>(
        'target',
        (_) => Behavior((_) => Behavior.same()),
      );

      final watcher = kit.system.spawn<String>('watcher', (ctx) {
        ctx.watch<String>(
          target: target,
          onTerminated: (_) {
            callbackInvoked = true;
            return 'dead';
          },
        );
        return Behavior((_) => Behavior.same());
      });

      // Stop watcher first, then stop target.
      kit.system.stop(watcher);
      kit.logs.clear();
      kit.system.stop(target);
      kit.flush();

      expect(callbackInvoked, isFalse);
      expect(kit.logs.any((l) => l.contains('[DeadLetter]')), isFalse);
    });

    test(
        'external onTerminated fires synchronously and supports manual disposal',
        () {
      final events = <String>[];

      final actorA = kit.system.spawn<String>(
        'actorA',
        (_) => Behavior((_) => Behavior.same()),
      );
      final actorB = kit.system.spawn<String>(
        'actorB',
        (_) => Behavior((_) => Behavior.same()),
      );

      kit.system.onTerminated(actorA, (dead, reason) {
        events.add('${dead.name}:${reason.runtimeType}');
      });

      final disposeB = kit.system.onTerminated(actorB, (dead, _) {
        events.add(dead.name);
      });

      disposeB();
      kit.system.stop(actorB);
      expect(events, isEmpty);

      kit.system.stop(actorA);
      expect(events, ['actorA:ForcefullyStopped']);
    });

    test(
        'external onTerminated invokes callback immediately if target is already stopped',
        () {
      final target = kit.system.spawn<String>(
        'dead_target',
        (_) => Behavior((_) => Behavior.same()),
      );
      kit.system.stop(target);

      AnyActorRef? notifiedRef;
      TerminationReason? notifiedReason;

      final dispose = kit.system.onTerminated(target, (dead, reason) {
        notifiedRef = dead;
        notifiedReason = reason;
      });

      expect(notifiedRef, target);
      expect(
        notifiedReason,
        isA<ForcefullyStopped>().having(
          (r) => r.cause,
          'cause',
          StopCause.manual,
        ),
      );
      expect(dispose, returnsNormally);
    });

    test(
        'isolates throwing callback so remaining watchers still receive notification',
        () {
      var secondWatcherNotified = false;

      final target = kit.system.spawn<String>(
        'target',
        (_) => Behavior((_) => Behavior.same()),
      );

      kit.system.onTerminated(target, (_, __) {
        throw StateError('broken external listener');
      });

      kit.system.onTerminated(target, (_, __) {
        secondWatcherNotified = true;
      });

      kit.logs.clear();
      kit.system.stop(target);

      expect(secondWatcherNotified, isTrue);
      expect(
        kit.logs.any((l) => l.contains('DeathWatch callback error')),
        isTrue,
      );
    });
  });
}
