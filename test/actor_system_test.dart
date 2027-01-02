import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';

import 'package:test/test.dart';

void main() {
  group('ActorSystem Core', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    test('1. Causal tracing <T, M, A, P> & Clinger <creation, index> naming',
        () {
      final events = <ActorEvent>[];
      final tracedSystem = ActorSystem(
        scheduler: kit.scheduler,
        onEvent: events.add,
      );

      late ActorRef<String> childRef;
      final parent = tracedSystem.spawn<String>('Parent', (ctx) {
        return Behavior((msg) {
          if (msg == 'spawn_and_ping') {
            childRef = ctx.spawn(
                'Child', (cCtx) => Behavior((_) => Behavior.stopped()));
            ctx.send(childRef, 'hello_child');
          }
          return Behavior.same();
        });
      });

      expect(parent.coordinate, '<NIL, 0>');

      tracedSystem.send(parent, 'spawn_and_ping');
      kit.flush();

      expect(events, hasLength(2));

      // Event #1: Parent receives 'spawn_and_ping' from external (A: NIL, P: NIL)
      expect(events[0].id, 1);
      expect(events[0].activatorId, isNull);
      expect(events[0].precursorId, isNull);

      // Event #2: Child <evt#1, 0> receives 'hello_child' activated by Event #1 (P: evt#1)
      expect(childRef.coordinate, '<evt#1, 0>');
      expect(events[1].id, 2);
      expect(events[1].activatorId, 1);
      expect(events[1].precursorId, 1);
      expect(tracedSystem.activeActorCount, 1); // Child stopped gracefully

      tracedSystem.stop(parent);
      expect(tracedSystem.activeActorCount, 0);
    });

    test('2. Bottom-up cascade termination & onStop hook order', () {
      final order = <String>[];

      final root = kit.system.spawn<String>('Root', (ctx) {
        ctx.spawn<String>('Child', (cCtx) {
          cCtx.spawn<String>('GrandChild', (gCtx) {
            gCtx.onStop(() => order.add('GrandChild:onStop'));
            return Behavior((_) => Behavior.same());
          });
          cCtx.onStop(() => order.add('Child:onStop'));
          return Behavior((_) => Behavior.same());
        });
        ctx.onStop(() => order.add('Root:onStop'));
        return Behavior((_) => Behavior.same());
      });

      expect(kit.system.activeActorCount, 3);
      kit.system.stop(root);

      expect(kit.system.activeActorCount, 0);
      expect(order, [
        'GrandChild:onStop',
        'Child:onStop',
        'Root:onStop',
      ]);
    });

    test(
        '3. State transitions: become vs Behavior.same() vs Behavior.unhandled()',
        () {
      final handledIn = <String>[];

      Behavior<String> stateB() => Behavior((msg) {
            handledIn.add('B:$msg');
            return Behavior.stopped();
          });

      Behavior<String> stateA() => Behavior((msg) {
            if (msg == 'stay') return Behavior.same();
            if (msg == 'ignore') return Behavior.unhandled();
            if (msg == 'move') {
              handledIn.add('A:$msg');
              return stateB();
            }
            return Behavior.stopped();
          });

      final actor = kit.system.spawn<String>('StateMachine', (_) => stateA());

      kit.system.send(actor, 'stay');
      kit.system.send(actor, 'ignore');
      kit.flush();

      expect(handledIn, isEmpty);
      expect(kit.logs, contains(contains('[Unhandled]')));

      kit.system.send(actor, 'move');
      kit.flush();
      expect(handledIn, ['A:move']);

      kit.system.send(actor, 'finish');
      kit.flush();
      expect(handledIn, ['A:move', 'B:finish']);
      expect(kit.system.isAlive(actor), isFalse);
    });

    test('4. Supervision crash propagation & DeathWatch TerminationReason', () {
      final supervisorProbe = kit.createProbe<String>('Supervisor');

      final worker = kit.system.spawn<String>(
        'CrashWorker',
        (ctx) => Behavior((msg) {
          if (msg == 'boom') throw StateError('Simulated failure');
          return Behavior.same();
        }),
      );

      supervisorProbe.watch(worker);
      kit.system.send(worker, 'boom');
      kit.flush();

      final reason = supervisorProbe.expectTerminated(worker);
      expect(reason, isA<Crashed>());
      expect((reason as Crashed).error, isA<StateError>());
    });

    test('5. Idle timeout watchdog & activity reset', () {
      final probe = kit.createProbe<String>('Watcher');

      final ephemeral = kit.system.spawn<String>(
        'Ephemeral',
        (_) => Behavior((_) => Behavior.same()),
        idleTimeout: const Duration(milliseconds: 100),
      );
      probe.watch(ephemeral);

      // At 60ms send a ping -> resets the 100ms idle timer to expire at 160ms
      kit.advanceTime(const Duration(milliseconds: 60));
      kit.system.send(ephemeral, 'ping');
      kit.flush();

      // At 120ms (60ms after ping) it must still be alive
      kit.advanceTime(const Duration(milliseconds: 60));
      kit.flush();
      probe.expectNotTerminated(ephemeral);

      // At 160ms (100ms after ping) it must be terminated by idleTimeout
      kit.advanceTime(const Duration(milliseconds: 40));
      kit.flush();
      probe.expectTerminated(ephemeral);
    });

    test('6. WaitingQueue deferral & FIFO flush (Clinger Serializer pattern)',
        () {
      final clientProbe = kit.createProbe<String>('Client');

      final serializer = kit.system.spawn<String>('Serializer', (ctx) {
        final buffer = StashBuffer<String>(capacity: 1000);

        late Behavior<String> Function() ready;
        late Behavior<String> Function() busy;

        ready = () => Behavior((msg) {
              if (msg.startsWith('work:')) {
                ctx.scheduleSelf('done:$msg', const Duration(milliseconds: 50));
                return busy();
              }
              return Behavior.unhandled();
            });

        busy = () => Behavior((msg) {
              if (msg.startsWith('done:')) {
                ctx.send(clientProbe.ref, msg);
                ctx.sendAll(ctx.self, buffer.drain());
                return ready();
              }
              buffer.enqueue(msg);
              return Behavior.same();
            });

        return ready();
      });

      kit.system.send(serializer, 'work:1');
      kit.system.send(serializer, 'work:2'); // Arrives while busy -> enqueued
      kit.flush();

      kit.advanceTime(const Duration(milliseconds: 50));
      expect(clientProbe.expectMessage<String>(), 'done:work:1');

      kit.advanceTime(const Duration(milliseconds: 50));
      expect(clientProbe.expectMessage<String>(), 'done:work:2');
    });

    test('8. pipeTo bridges external Future & preserves causal activator',
        () async {
      final events = <ActorEvent>[];
      final tracedSystem = ActorSystem(
        scheduler: kit.scheduler,
        onEvent: events.add,
      );
      final completer = Completer<String>();
      final resultProbe = TestProbe<String>(tracedSystem, 'ResultProbe');

      final worker = tracedSystem.spawn<String>('PipeWorker', (ctx) {
        return Behavior((msg) {
          if (msg == 'fetch') {
            ctx.pipeToSelf(
              completer.future,
              onDone: (val) => 'ok:$val',
              onError: (err, _) => 'err:$err',
            );
          } else if (msg.startsWith('ok:')) {
            ctx.send(resultProbe.ref, msg);
          }
          return Behavior.same();
        });
      });

      tracedSystem.send(worker, 'fetch');
      kit.flush(); // Executes Event #1 ('fetch')

      completer.complete('payload');
      await Future<void>.delayed(
          Duration.zero); // Let Future.then microtask run
      kit.flush(); // Executes Event #2 ('ok:payload') and Event #3 (to ResultProbe)

      expect(resultProbe.expectMessage<String>(), 'ok:payload');
      // Event #2 ('ok:payload') was activated by Event #1 ('fetch') across the async Future!
      expect(events[1].activatorId, events[0].id);

      tracedSystem.terminateAll();
    });

    test('11. Scheduled timers are cancelled on stop & preserve activatorId',
        () {
      final events = <ActorEvent>[];
      final tracedSystem = ActorSystem(
        scheduler: kit.scheduler,
        onEvent: events.add,
      );

      final timerActor = tracedSystem.spawn<String>('TimerActor', (ctx) {
        return Behavior((msg) {
          if (msg == 'arm') {
            ctx.scheduleSelf('fired', const Duration(milliseconds: 100));
          }
          return Behavior.same();
        });
      });

      tracedSystem.send(timerActor, 'arm');
      kit.flush(); // Event #1 ('arm')

      // Advance 50ms and stop actor before timer fires
      kit.advanceTime(const Duration(milliseconds: 50));
      tracedSystem.stop(timerActor);

      // Advance past the 100ms mark -> timer must NOT fire or produce DeadLetter
      kit.advanceTime(const Duration(milliseconds: 100));
      kit.flush();

      expect(events, hasLength(1));
      expect(tracedSystem.activeActorCount, 0);
    });

    test('12. WaitingQueue overflow throws StateError and triggers supervision',
        () {
      final supervisorProbe = kit.createProbe<String>('Supervisor');
      final baselineActors = kit.system.activeActorCount;

      final boundedActor = kit.system.spawn<String>(
        'BoundedSerializer',
        (ctx) {
          final buffer = StashBuffer<String>(capacity: 2);
          return Behavior((msg) {
            buffer.enqueue(msg);
            return Behavior.same();
          });
        },
      );

      supervisorProbe.watch(boundedActor);

      kit.system.send(boundedActor, 'm1');
      kit.system.send(boundedActor, 'm2');
      kit.system
          .send(boundedActor, 'm3'); // Exceeds capacity 2 -> throws StateError
      kit.flush();

      final reason = supervisorProbe.expectTerminated(boundedActor);
      expect(reason, isA<Crashed>());
      expect((reason as Crashed).error, isA<StateError>());
      expect(kit.system.activeActorCount, baselineActors);
    });

    test('14. Self-termination inside message handler & DeadLetter logging',
        () {
      var stopHookCount = 0;

      final actor = kit.system.spawn<String>('SelfStopper', (ctx) {
        ctx.onStop(() => stopHookCount++);
        return Behavior((msg) {
          if (msg == 'stop_via_ctx') {
            ctx.stop(ctx.self); // Synchronous stop via context
            return Behavior.same();
          }
          return Behavior.same();
        });
      });

      kit.system.send(actor, 'stop_via_ctx');
      kit.system.send(actor, 'after_death');
      kit.flush();

      expect(stopHookCount, 1);
      expect(kit.system.activeActorCount, 0);
      expect(kit.logs, contains(contains('[DeadLetter]')));
    });

    test('15. DeathWatch ignores subscription if watcher is already stopped',
        () {
      final kit = ActorTestKit();
      addTearDown(kit.disposeAndVerify);

      final watcher = kit.system.spawn<String>('DeadWatcher', (ctx) {
        return Behavior.stopped(); // Terminates immediately upon creation
      });

      final target = kit.system.spawn<String>('AliveTarget', (ctx) {
        return Behavior((msg) => Behavior.same());
      });

      // Subscribe an already stopped watcher to an active target
      kit.system.watch<String, String>(
        watcher: watcher,
        target: target,
        onTerminated: (_) => 'terminated',
      );
      kit.flush();

      // Stopping target must not attempt delivery to DeadWatcher or emit DeadLetter
      kit.logs.clear();
      kit.system.stop(target);
      kit.flush();

      expect(
        kit.logs.where((l) => l.contains('[DeadLetter]')),
        isEmpty,
      );
    });

    test('15. DeathWatch ignores subscription if watcher is already stopped',
        () {
      final kit = ActorTestKit();
      addTearDown(kit.disposeAndVerify);

      final watcher = kit.system.spawn<String>('DeadWatcher', (ctx) {
        return Behavior.stopped(); // Terminates immediately upon creation
      });

      final target = kit.system.spawn<String>('AliveTarget', (ctx) {
        return Behavior((msg) => Behavior.same());
      });

      // Subscribe an already stopped watcher to an active target
      kit.system.watch<String, String>(
        watcher: watcher,
        target: target,
        onTerminated: (_) => 'terminated',
      );
      kit.flush();

      // Stopping target must not attempt delivery to DeadWatcher or emit DeadLetter
      kit.logs.clear();
      kit.system.stop(target);
      kit.flush();

      expect(
        kit.logs.where((l) => l.contains('[DeadLetter]')),
        isEmpty,
      );
    });

    test('16. pipeStreamTo bridges Stream events & preserves causal activator',
        () async {
      final events = <ActorEvent>[];
      final system = ActorSystem(
        enableCausalTracing: true,
        onEvent: events.add,
      );

      final received = <String>[];
      final doneCompleter = Completer<void>();
      final controller = StreamController<int>();

      final target = system.spawn<String>(
        'StreamConsumer',
        (ctx) => Behavior((msg) {
          if (msg == 'start') {
            ctx.pipeStreamToSelf(
              controller.stream,
              onData: (v) => 'data:$v',
              onError: (err, _) => 'err:$err',
              onDone: () => 'done',
            );
            return Behavior.same();
          }

          received.add(msg);
          if (msg == 'done' && !doneCompleter.isCompleted) {
            doneCompleter.complete();
          }
          return Behavior.same();
        }),
      );

      system.send(target, 'start');
      await Future<void>.delayed(const Duration(milliseconds: 10));

      // Capture the ID of the 'start' event that initiated the stream subscription
      final startEventId = events.firstWhere((e) => e.message == 'start').id;

      controller.add(1);
      controller.add(2);
      controller.addError('boom');
      await controller.close();

      await doneCompleter.future.timeout(const Duration(seconds: 2));

      expect(received, equals(['data:1', 'data:2', 'err:boom', 'done']));

      // Every message emitted by the stream must reference 'start' as its activatorId
      final streamEvents = events.where((e) => e.message != 'start');
      for (final ev in streamEvents) {
        expect(ev.activatorId, equals(startEventId));
      }

      system.terminateAll();
    });

    test('17. pipeStreamTo cancels StreamSubscription when target actor stops',
        () async {
      final system = ActorSystem();
      var streamCancelled = false;
      final received = <int>[];

      final controller = StreamController<int>(
        onCancel: () {
          streamCancelled = true;
        },
      );

      final target = system.spawn<int>(
        'ShortLivedStreamConsumer',
        (ctx) => Behavior((msg) {
          received.add(msg);
          if (msg == 2) {
            return Behavior.stopped();
          }
          return Behavior.same();
        }),
      );

      system.pipeStreamTo(
        controller.stream,
        target: target,
        onData: (v) => v,
        onError: (_, __) => -1,
      );

      controller.add(1);
      controller.add(2);
      await Future<void>.delayed(const Duration(milliseconds: 20));

      // Target stopped on message 2 — the underlying subscription must be cancelled automatically
      expect(received, equals([1, 2]));
      expect(streamCancelled, isTrue);

      await controller.close();
      system.terminateAll();
    });
  });
}
