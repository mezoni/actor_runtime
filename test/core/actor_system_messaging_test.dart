import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:test/test.dart';

void main() {
  group('ActorSystem Messaging, Timers & Causality', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    test('delivers send and sendAll messages in strict FIFO order', () {
      final probe = kit.createProbe<int>('receiver');
      late ActorContext<String> senderCtx;

      final sender = kit.system.spawn<String>('sender', (ctx) {
        senderCtx = ctx;
        return Behavior((_) => Behavior.same());
      });

      senderCtx.sendAll(probe.ref, [1, 2, 3]);
      senderCtx.send(probe.ref, 4);
      kit.flush();

      expect(probe.expectMessage<int>(), 1);
      expect(probe.expectMessage<int>(), 2);
      expect(probe.expectMessage<int>(), 3);
      expect(probe.expectMessage<int>(), 4);
      probe.expectNoMessage();
      expect(sender.name, 'sender');
    });

    test(
        'cancels pending delayed send and scheduleOnce timers when target stops',
        () {
      final probe = kit.createProbe<String>('target');

      kit.system.send(
        probe.ref,
        'delayed_send',
        delay: const Duration(milliseconds: 50),
      );
      final timer = kit.system.scheduleOnce(
        probe.ref,
        'scheduled_once',
        const Duration(milliseconds: 80),
      );

      expect(timer.isActive, isTrue);

      // Stop target before timers expire.
      kit.system.stop(probe.ref);
      expect(timer.isActive, isFalse);

      // Advance clock past both delays — neither message should be delivered or logged as dead letter later.
      kit.logs.clear();
      kit.advanceTime(const Duration(milliseconds: 100));
      probe.expectNoMessage();
      expect(kit.logs, isEmpty);
    });

    test(
        'returns cancelled timer and logs dead letter when scheduling to stopped actor',
        () {
      final probe = kit.createProbe<String>('target');
      kit.system.stop(probe.ref);
      kit.logs.clear();

      final timer = kit.system.scheduleOnce(
        probe.ref,
        'late_msg',
        const Duration(milliseconds: 20),
      );

      expect(timer.isActive, isFalse);
      expect(kit.logs.single, contains('[DeadLetter]'));
    });

    test(
        'logs unhandled warning without stopping actor on Behavior.unhandled()',
        () {
      final probe = kit.createProbe<String>('probe');

      final actor = kit.system.spawn<Object>('handler', (ctx) {
        return Behavior((msg) {
          if (msg is String) {
            ctx.send(probe.ref, msg);
            return Behavior.same();
          }
          return Behavior.unhandled();
        });
      });

      kit.logs.clear();
      kit.system.send(actor, 42);
      kit.system.send(actor, 'ok');
      kit.flush();

      expect(kit.logs.any((l) => l.contains('[Unhandled]')), isTrue);
      expect(probe.expectMessage<String>(), 'ok');
      expect(kit.system.activeActors, contains(actor));
    });

    test(
        'converts uncaught exception in behavior into Crashed termination reason',
        () {
      final watcher = kit.createProbe<String>('watcher');

      final faulty = kit.system.spawn<String>('faulty', (_) {
        return Behavior((msg) {
          if (msg == 'boom') {
            throw StateError('worker exploded');
          }
          return Behavior.same();
        });
      });

      watcher.watch(faulty);
      kit.flush();

      kit.system.send(faulty, 'boom');
      kit.flush();

      final reason = watcher.expectTerminated(faulty);
      expect(
        reason,
        isA<Crashed>().having((r) => r.error, 'error', isA<StateError>()),
      );
      expect(kit.system.activeActors, isNot(contains(faulty)));
    });

    test('preserves causal activator chain across multi-hop actor interactions',
        () {
      final probe = kit.createProbe<String>('sink');

      final step2 = kit.system.spawn<String>('step2', (ctx) {
        return Behavior((msg) {
          ctx.send(probe.ref, '$msg->step2');
          return Behavior.same();
        });
      });

      final step1 = kit.system.spawn<String>('step1', (ctx) {
        return Behavior((msg) {
          ctx.send(step2, '$msg->step1');
          return Behavior.same();
        });
      });

      kit.system.send(step1, 'start');
      kit.flush();

      expect(probe.expectMessage<String>(), 'start->step1->step2');

      final sinkEvent = kit.events.lastWhere((e) => e.target == probe.ref);
      final chain = kit.traceCausesOf(sinkEvent.id);

      expect(chain.map((e) => e.target), [step1, step2, probe.ref]);
      expect(chain.first.activatorId, isNull);
    });

    test(
        'isolates exceptions thrown by onEvent observer without dropping delivery',
        () {
      final brokenSystem = ActorSystem(
        scheduler: kit.scheduler,
        onEvent: (_) => throw StateError('tracer failed'),
      );

      brokenSystem.logger.listen((record) {
        kit.logs.add(record.toString());
      });

      var delivered = false;
      final actor = brokenSystem.spawn<String>('actor', (_) {
        return Behavior((_) {
          delivered = true;
          return Behavior.same();
        });
      });

      brokenSystem.send(actor, 'ping');
      kit.flush();

      expect(delivered, isTrue);
      expect(kit.logs.any((l) => l.contains('[TracerError]')), isTrue);

      brokenSystem.disposeAndVerify();
    });
  });
}
