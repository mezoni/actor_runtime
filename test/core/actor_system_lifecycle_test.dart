import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:test/test.dart';

void main() {
  group('ActorSystem Lifecycle & Hierarchy', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    test('spawns root actor, tracks active count, and stops gracefully', () {
      var stopHookCalled = false;

      final ref = kit.system.spawn<String>('worker', (ctx) {
        return Behavior(
          (msg) => msg == 'quit' ? Behavior.stopped() : Behavior.same(),
          onStop: () => stopHookCalled = true,
        );
      });

      expect(kit.system.activeActorCount, 1);
      expect(kit.system.activeActors, contains(ref));

      kit.system.send(ref, 'quit');
      kit.flush();

      expect(stopHookCalled, isTrue);
      expect(kit.system.activeActorCount, 0);
      expect(kit.system.activeActors, isEmpty);
    });

    test('immediately stops actor if factory returns Behavior.stopped()', () {
      final ref = kit.system.spawn<int>('instant_stop', (ctx) {
        return Behavior.stopped();
      });

      expect(kit.system.activeActorCount, 0);
      expect(kit.system.activeActors, isNot(contains(ref)));
    });

    test('cleans up and rethrows if actor factory throws during spawn', () {
      expect(
        () => kit.system.spawn<int>('broken_spawn', (ctx) {
          throw StateError('init failed');
        }),
        throwsStateError,
      );

      expect(kit.system.activeActorCount, 0);
    });

    test('throws StateError when spawning child under stopped parent', () {
      late ActorContext<String> capturedCtx;
      final parent = kit.system.spawn<String>('parent', (ctx) {
        capturedCtx = ctx;
        return Behavior((_) => Behavior.same());
      });

      kit.system.stop(parent);

      expect(
        () => capturedCtx.spawn<int>('orphan', (_) => Behavior.same()),
        throwsStateError,
      );
    });

    test('terminates hierarchy strictly bottom-up (children before parent)',
        () {
      final cleanupOrder = <String>[];

      late ActorRef<String> parentRef;
      late ActorRef<String> child1Ref;
      late ActorRef<String> child2Ref;
      late ActorRef<String> grandChildRef;

      parentRef = kit.system.spawn<String>('parent', (parentCtx) {
        child1Ref = parentCtx.spawn<String>('child1', (child1Ctx) {
          grandChildRef = child1Ctx.spawn<String>('grandchild', (_) {
            return Behavior(
              (_) => Behavior.same(),
              onExit: () => cleanupOrder.add('grandchild:exit'),
              onStop: () => cleanupOrder.add('grandchild:stop'),
            );
          });

          return Behavior(
            (_) => Behavior.same(),
            onExit: () => cleanupOrder.add('child1:exit'),
            onStop: () => cleanupOrder.add('child1:stop'),
          );
        });

        child2Ref = parentCtx.spawn<String>('child2', (_) {
          return Behavior(
            (_) => Behavior.same(),
            onExit: () => cleanupOrder.add('child2:exit'),
            onStop: () => cleanupOrder.add('child2:stop'),
          );
        });

        return Behavior(
          (_) => Behavior.same(),
          onExit: () => cleanupOrder.add('parent:exit'),
          onStop: () => cleanupOrder.add('parent:stop'),
        );
      });

      expect(kit.system.activeActorCount, 4);
      expect(kit.system.childrenOf(parentRef), {child1Ref, child2Ref});
      expect(kit.system.childrenOf(child1Ref), {grandChildRef});

      kit.system.stop(parentRef);

      expect(kit.system.activeActorCount, 0);
      expect(cleanupOrder, [
        'grandchild:exit',
        'grandchild:stop',
        'child1:exit',
        'child1:stop',
        'child2:exit',
        'child2:stop',
        'parent:exit',
        'parent:stop',
      ]);
    });

    test('stopAllChildren stops only direct subtrees and keeps parent alive',
        () {
      final stopped = <String>[];
      late ActorContext<String> parentCtx;

      final parent = kit.system.spawn<String>('parent', (ctx) {
        parentCtx = ctx;
        ctx.spawn<String>('c1', (_) {
          return Behavior((_) => Behavior.same(),
              onStop: () => stopped.add('c1'));
        });
        ctx.spawn<String>('c2', (_) {
          return Behavior((_) => Behavior.same(),
              onStop: () => stopped.add('c2'));
        });
        return Behavior((_) => Behavior.same(),
            onStop: () => stopped.add('parent'));
      });

      expect(kit.system.activeActorCount, 3);

      parentCtx.stopAllChildren();

      expect(stopped, ['c1', 'c2']);
      expect(kit.system.activeActorCount, 1);
      expect(kit.system.activeActors, contains(parent));
      expect(kit.system.childrenOf(parent), isEmpty);
    });

    test('idleTimeout stops inactive actor and resets upon message delivery',
        () {
      final probe = kit.createProbe<String>('watcher');

      final worker = kit.system.spawn<String>(
        'idle_worker',
        (_) => Behavior((_) => Behavior.same()),
        idleTimeout: const Duration(milliseconds: 100),
      );
      probe.watch(worker);
      kit.flush();

      // Still alive at 60ms; send a message to reset the watchdog.
      kit.advanceTime(const Duration(milliseconds: 60));
      probe.expectNotTerminated(worker);
      kit.system.send(worker, 'ping');
      kit.flush();

      // 60ms after the last message (120ms total) — still alive.
      kit.advanceTime(const Duration(milliseconds: 60));
      probe.expectNotTerminated(worker);

      // Remaining 40ms elapses — triggers idleTimeout termination.
      kit.advanceTime(const Duration(milliseconds: 40));
      final reason = probe.expectTerminated(worker);
      expect(
        reason,
        isA<ForcefullyStopped>().having(
          (r) => r.cause,
          'cause',
          StopCause.idleTimeout,
        ),
      );
    });

    test(
        'onExit runs once per behavior transition and does not double-fire on dispose',
        () {
      final events = <String>[];

      Behavior<String> stateB() {
        return Behavior(
          (_) => Behavior.stopped(),
          onExit: () => events.add('exitB'),
          onStop: () => events.add('stopB'),
        );
      }

      Behavior<String> stateA() {
        return Behavior(
          (msg) {
            if (msg == 'next') return stateB();
            if (msg == 'same') return Behavior.same();
            return Behavior.ignored();
          },
          onExit: () => events.add('exitA'),
          onStop: () => events.add('stopA'),
        );
      }

      final ref = kit.system.spawn<String>('fsm_like', (_) => stateA());

      // Directives same and ignored must not trigger onExit.
      kit.system.send(ref, 'same');
      kit.system.send(ref, 'ignored');
      kit.flush();
      expect(events, isEmpty);

      // Transition A -> B triggers exitA.
      kit.system.send(ref, 'next');
      kit.flush();
      expect(events, ['exitA']);

      // Stopping in state B triggers exitB and stopB without re-firing exitA/stopA.
      kit.system.send(ref, 'stop');
      kit.flush();
      expect(events, ['exitA', 'exitB', 'stopB']);
    });
  });
}
