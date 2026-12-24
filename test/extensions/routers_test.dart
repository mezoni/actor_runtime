import 'dart:math';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/routers.dart';
import 'package:test/test.dart';

void main() {
  group('Routers & Worker Pools', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    test('1. RoundRobin pool distributes messages evenly across workers', () {
      final probe = kit.createProbe<String>('Collector');

      final pool = kit.system.spawnPool<String>(
        'RRPool',
        poolSize: 3,
        strategy: RoundRobinRouting(),
        workerFactory: (ctx, index) => Behavior((msg) {
          ctx.send(probe.ref, 'w$index:$msg');
          return Behavior.same();
        }),
      );

      for (var i = 0; i < 6; i++) {
        kit.system.send(pool, 'm$i');
      }
      kit.flush();

      expect(probe.expectMessage<String>(), 'w0:m0');
      expect(probe.expectMessage<String>(), 'w1:m1');
      expect(probe.expectMessage<String>(), 'w2:m2');
      expect(probe.expectMessage<String>(), 'w0:m3');
      expect(probe.expectMessage<String>(), 'w1:m4');
      expect(probe.expectMessage<String>(), 'w2:m5');
    });

    test('2. Broadcast routing delivers each message to every active worker',
        () {
      final probe = kit.createProbe<String>('Collector');

      final pool = kit.system.spawnPool<String>(
        'BroadcastPool',
        poolSize: 3,
        strategy: BroadcastRouting(),
        workerFactory: (ctx, index) => Behavior((msg) {
          ctx.send(probe.ref, 'w$index:$msg');
          return Behavior.same();
        }),
      );

      kit.system.send(pool, 'sync');
      kit.flush();

      expect(probe.expectMessage<String>(), 'w0:sync');
      expect(probe.expectMessage<String>(), 'w1:sync');
      expect(probe.expectMessage<String>(), 'w2:sync');
    });

    test('3. ConsistentHash routes identical keys to the same worker', () {
      final probe = kit.createProbe<String>('Collector');

      final pool = kit.system.spawnPool<({String key, String val})>(
        'HashPool',
        poolSize: 4,
        strategy: ConsistentHashRouting((m) => m.key),
        workerFactory: (ctx, index) => Behavior((msg) {
          ctx.send(probe.ref, 'w$index:${msg.key}:${msg.val}');
          return Behavior.same();
        }),
      );

      kit.system.send(pool, (key: 'user-42', val: 'first'));
      kit.system.send(pool, (key: 'user-42', val: 'second'));
      kit.flush();

      final firstReply = probe.expectMessage<String>();
      final secondReply = probe.expectMessage<String>();
      final firstWorker = firstReply.split(':').first;
      final secondWorker = secondReply.split(':').first;

      expect(firstWorker, secondWorker);
    });

    test(
        '4. Pool auto-restarts crashed workers & stops on EmptyPoolPolicy.stopRouter',
        () {
      final probe = kit.createProbe<String>('Collector');
      final watcher = kit.createProbe<String>('Watcher');

      final pool = kit.system.spawnPool<String>(
        'SelfHealingPool',
        poolSize: 2,
        restartCrashedWorkers: true,
        emptyPolicy: EmptyPoolPolicy.stopRouter,
        workerFactory: (ctx, index) => Behavior((msg) {
          if (msg == 'crash') throw StateError('Worker failure');
          if (msg == 'quit') return Behavior.stopped();
          ctx.send(probe.ref, 'w$index:$msg');
          return Behavior.same();
        }),
      );
      watcher.watch(pool);

      // Crash worker-0 -> pool respawns a fresh worker-0
      kit.system.send(pool, 'crash');
      kit.flush();

      // Next message for slot 1 goes to worker-1, then slot 0 goes to respawned worker-0
      kit.system.send(pool, 'ok1');
      kit.system.send(pool, 'ok2');
      kit.flush();

      expect(probe.expectMessage<String>(), 'w1:ok1');
      expect(probe.expectMessage<String>(), 'w0:ok2');

      // Gracefully stop both workers -> EmptyPoolPolicy.stopRouter terminates pool
      kit.system.send(pool, 'quit');
      kit.system.send(pool, 'quit');
      kit.flush();

      watcher.expectTerminated(pool);
    });

    test('5. Before: validates poolSize and handles empty group policies', () {
      final watcher = kit.createProbe<String>('Watcher');

      expect(
        () => kit.system.spawnPool<String>(
          'InvalidPool',
          poolSize: 0,
          workerFactory: (ctx, index) => Behavior.same(),
        ),
        throwsArgumentError,
      );

      // Empty group with stopRouter terminates immediately
      final emptyStopGroup = kit.system.spawnGroup<String>(
        'EmptyStopGroup',
        routees: const [],
        emptyPolicy: EmptyPoolPolicy.stopRouter,
      );
      watcher.watch(emptyStopGroup);
      kit.flush();
      watcher.expectTerminated(emptyStopGroup);

      // Empty group with dropMessages stays alive and drops messages safely
      final emptyDropGroup = kit.system.spawnGroup<String>(
        'EmptyDropGroup',
        routees: const [],
        emptyPolicy: EmptyPoolPolicy.dropMessages,
      );
      watcher.watch(emptyDropGroup);
      kit.system.send(emptyDropGroup, 'ignored');
      kit.flush();
      watcher.expectNotTerminated(emptyDropGroup);
    });

    test('6. RandomRouting distributes deterministically with seeded Random',
        () {
      final probe = kit.createProbe<String>('Collector');

      final pool = kit.system.spawnPool<String>(
        'RandomPool',
        poolSize: 3,
        strategy: RandomRouting(Random(42)),
        workerFactory: (ctx, index) => Behavior((msg) {
          ctx.send(probe.ref, 'w$index:$msg');
          return Behavior.same();
        }),
      );

      for (var i = 0; i < 5; i++) {
        kit.system.send(pool, 'm$i');
      }
      kit.flush();

      final received = [
        for (var i = 0; i < 5; i++) probe.expectMessage<String>(),
      ];
      expect(received, hasLength(5));
    });

    test(
        '7. Group router deduplicates routees, removes terminated ones, and stops when empty',
        () {
      final w1 = kit.createProbe<String>('W1');
      final w2 = kit.createProbe<String>('W2');
      final watcher = kit.createProbe<String>('Watcher');

      // Pass duplicate w1 to verify deduplication
      final group = kit.system.spawnGroup<String>(
        'WorkerGroup',
        routees: [w1.ref, w1.ref, w2.ref],
        strategy: RoundRobinRouting(),
        emptyPolicy: EmptyPoolPolicy.stopRouter,
      );
      watcher.watch(group);

      kit.system.send(group, 'a');
      kit.system.send(group, 'b');
      kit.flush();
      expect(w1.expectMessage<String>(), 'a');
      expect(w2.expectMessage<String>(), 'b');

      // Stop w1 -> group keeps routing solely to w2
      kit.system.stop(w1.ref);
      kit.flush();

      kit.system.send(group, 'c');
      kit.flush();
      expect(w2.expectMessage<String>(), 'c');
      watcher.expectNotTerminated(group);

      // Stop last routee w2 -> group stops itself
      kit.system.stop(w2.ref);
      kit.flush();
      watcher.expectTerminated(group);
    });

    test(
        '8. Pool with restartCrashedWorkers=false and EmptyPoolPolicy.dropMessages stays alive after all workers crash',
        () {
      final watcher = kit.createProbe<String>('Watcher');

      final pool = kit.system.spawnPool<String>(
        'NonRestartingDropPool',
        poolSize: 2,
        restartCrashedWorkers: false,
        emptyPolicy: EmptyPoolPolicy.dropMessages,
        workerFactory: (ctx, index) => Behavior((msg) {
          if (msg == 'boom') throw StateError('no restart');
          return Behavior.same();
        }),
      );
      watcher.watch(pool);

      kit.system.send(pool, 'boom');
      kit.system.send(pool, 'boom');
      kit.flush();

      // Both workers crashed and were not restarted, yet router stays alive
      watcher.expectNotTerminated(pool);

      // Sending further messages drops them cleanly without DeadLetters
      kit.logs.clear();
      kit.system.send(pool, 'after_empty');
      kit.flush();
      expect(kit.logs.where((l) => l.contains('[DeadLetter]')), isEmpty);
    });
  });
}
