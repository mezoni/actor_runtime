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
        ctx.onStop(() => stopHookCalled = true);
        return Behavior(
          (msg) => msg == 'quit' ? Behavior.stopped() : Behavior.same(),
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
          grandChildRef =
              child1Ctx.spawn<String>('grandchild', (grandChildCtx) {
            grandChildCtx.onStop(() => cleanupOrder.add('grandchild:stop'));
            return Behavior((_) => Behavior.same());
          });

          child1Ctx.onStop(() => cleanupOrder.add('child1:stop'));
          return Behavior((_) => Behavior.same());
        });

        child2Ref = parentCtx.spawn<String>('child2', (child2Ctx) {
          child2Ctx.onStop(() => cleanupOrder.add('child2:stop'));
          return Behavior((_) => Behavior.same());
        });

        parentCtx.onStop(() => cleanupOrder.add('parent:stop'));
        return Behavior((_) => Behavior.same());
      });

      expect(kit.system.activeActorCount, 4);
      expect(kit.system.childrenOf(parentRef), {child1Ref, child2Ref});
      expect(kit.system.childrenOf(child1Ref), {grandChildRef});

      kit.system.stop(parentRef);

      expect(kit.system.activeActorCount, 0);
      expect(cleanupOrder, [
        'grandchild:stop',
        'child1:stop',
        'child2:stop',
        'parent:stop',
      ]);
    });

    test('stopAllChildren stops only direct subtrees and keeps parent alive',
        () {
      final stopped = <String>[];
      late ActorContext<String> parentCtx;

      final parent = kit.system.spawn<String>('parent', (ctx) {
        parentCtx = ctx;
        ctx.spawn<String>('c1', (c1Ctx) {
          c1Ctx.onStop(() => stopped.add('c1'));
          return Behavior((_) => Behavior.same());
        });
        ctx.spawn<String>('c2', (c2Ctx) {
          c2Ctx.onStop(() => stopped.add('c2'));
          return Behavior((_) => Behavior.same());
        });
        ctx.onStop(() => stopped.add('parent'));
        return Behavior((_) => Behavior.same());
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
        'multiple onStop hooks persist across behavior transitions and fire on stop',
        () {
      final events = <String>[];

      Behavior<String> stateB(ActorContext<String> ctx) {
        return Behavior((msg) {
          if (msg == 'arm') {
            ctx.onStop(() => events.add('stopB'));
            return Behavior.same();
          }
          return Behavior.stopped();
        });
      }

      Behavior<String> stateA(ActorContext<String> ctx) {
        return Behavior((msg) {
          if (msg == 'arm') {
            ctx.onStop(() => events.add('stopA'));
            return Behavior.same();
          }
          if (msg == 'next') return stateB(ctx);
          if (msg == 'same') return Behavior.same();
          return Behavior.ignored();
        });
      }

      final ref = kit.system.spawn<String>('fsm_like', stateA);

      kit.system.send(ref, 'arm');
      kit.system.send(ref, 'same');
      kit.system.send(ref, 'ignored');
      kit.system.send(ref, 'next');
      kit.flush();
      expect(events, isEmpty);

      kit.system.send(ref, 'arm');
      kit.system.send(ref, 'stop');
      kit.flush();
      expect(events, ['stopA', 'stopB']);
    });

    test('state-scoped onStop can be detached via disposer on transition', () {
      final events = <String>[];

      Behavior<String> stateB(ActorContext<String> ctx) {
        return Behavior((msg) {
          if (msg == 'arm') {
            ctx.onStop(() => events.add('stopB'));
            return Behavior.same();
          }
          return Behavior.stopped();
        });
      }

      Behavior<String> stateA(ActorContext<String> ctx) {
        void Function()? removeStopA;
        return Behavior((msg) {
          if (msg == 'arm') {
            removeStopA = ctx.onStop(() => events.add('stopA'));
            return Behavior.same();
          }
          if (msg == 'next') {
            removeStopA?.call();
            return stateB(ctx);
          }
          return Behavior.same();
        });
      }

      final ref = kit.system.spawn<String>('fsm_scoped_stop', stateA);

      // Arm stopA in stateA, then detach it before transitioning A -> B.
      kit.system.send(ref, 'arm');
      kit.system.send(ref, 'next');
      kit.flush();
      expect(events, isEmpty);

      // Arm stopB in stateB, then stop (runs only stopB).
      kit.system.send(ref, 'arm');
      kit.system.send(ref, 'stop');
      kit.flush();
      expect(events, ['stopB']);
    });

    test('all onStop listeners execute and errors are logged when one throws',
        () {
      final logs = <String>[];
      final system = ActorSystem();
      final events = <String>[];
      system.logger.listen((record) {
        logs.add(record.toString());
      });

      final ref = system.spawn<String>('failing_stop_hooks', (ctx) {
        ctx.onStop(() => events.add('first'));
        ctx.onStop(() => throw StateError('boom in second'));
        ctx.onStop(() => events.add('third'));
        return Behavior((_) => Behavior.same());
      });

      system.stop(ref);

      expect(events, ['first', 'third']);
      expect(
        logs.any((l) =>
            l.contains('[CleanupError]') && l.contains('boom in second')),
        isTrue,
      );
      system.terminateAll();
    });
  });
}
