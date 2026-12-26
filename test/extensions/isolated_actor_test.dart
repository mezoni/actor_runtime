import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/isolated_actor.dart';
import 'package:actor_runtime/extensions/supervision.dart';
import 'package:actor_runtime/src/isolated_actor/in_memory_host_adapter.dart';
import 'package:test/test.dart';

sealed class _WorkerMsg implements IMessageEnvelope {}

final class _ComputeReq extends _WorkerMsg
    with MessageEnvelope<_WorkerMsg, int> {
  final int value;
  _ComputeReq(this.value);
}

final class _NotifyCmd extends _WorkerMsg
    with MessageEnvelope<_WorkerMsg, void> {
  final String tag;
  _NotifyCmd(this.tag);
}

final class _StopSelfCmd extends _WorkerMsg
    with MessageEnvelope<_WorkerMsg, void> {}

final class _CrashCmd extends _WorkerMsg
    with MessageEnvelope<_WorkerMsg, void> {}

void main() {
  group('spawnIsolated & LifecycleMonitor (Before / During / After)', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    // =========================================================================
    // BEFORE: Buffering prior to startup, early stop, and failed launch
    // =========================================================================

    test('1. Before: buffers outbound messages until adapter completes launch',
        () async {
      final adapter =
          InMemoryHostAdapter(deferLaunch: true, scheduler: kit.scheduler);
      final receivedOrder = <String>[];

      final worker = kit.system.spawnIsolated<_WorkerMsg>(
        'DeferredWorker',
        adapter: adapter,
        (ctx) => Behavior((msg) {
          switch (msg) {
            case _NotifyCmd(:final tag):
              receivedOrder.add(tag);
            case _ComputeReq(:final value):
              receivedOrder.add('req:$value');
              msg.reply(ctx, value * 2);
            case _StopSelfCmd():
              return Behavior.stopped();
            case _CrashCmd():
              throw StateError('boom');
          }
          return Behavior.same();
        }),
      );

      // Dispatch messages BEFORE launch completes
      kit.system.send(worker, _NotifyCmd('first'));
      kit.system.send(worker, _NotifyCmd('second'));
      final replyFuture = kit.system.askAsync(worker, _ComputeReq(21));
      await _pumpAll(kit);

      // Nothing delivered yet while launch is deferred
      expect(receivedOrder, isEmpty);

      // Complete launch -> monitor transitions to running and flushes buffer in FIFO order
      adapter.completePendingLaunch();
      await _pumpAll(kit);

      expect(receivedOrder, ['first', 'second', 'req:21']);
      expect(await replyFuture, 42);
    });

    test(
        '2. Before: stopping proxy before launch kills adapter and discards buffer',
        () async {
      final adapter = InMemoryHostAdapter(deferLaunch: true);
      var workerBooted = false;

      final worker = kit.system.spawnIsolated<_WorkerMsg>(
        'CancelledBeforeStart',
        adapter: adapter,
        (ctx) {
          workerBooted = true;
          return Behavior((_) => Behavior.same());
        },
      );

      kit.system.send(worker, _NotifyCmd('dropped'));
      kit.flush();

      // Stop proxy before adapter finishes launching
      kit.system.stop(worker);
      kit.flush();

      // Even if launch gate releases afterwards, worker must not boot
      adapter.completePendingLaunch();
      await Future<void>.delayed(Duration.zero);
      kit.advanceTime(Duration.zero);
      kit.flush();

      expect(adapter.isKilled, isTrue);
      expect(workerBooted, isFalse);
      expect(kit.system.activeActorCount, 0);
    });

    // =========================================================================
    // DURING: Concurrent asks, caller termination, abrupt exit, and supervision
    // =========================================================================

    test('3. During: multiplexes concurrent asks and cleans up dead callers',
        () async {
      final adapter = InMemoryHostAdapter();

      final worker = kit.system.spawnIsolated<_WorkerMsg>(
        'MultiplexWorker',
        adapter: adapter,
        (ctx) => Behavior((msg) {
          if (msg is _ComputeReq) {
            msg.reply(ctx, msg.value + 100);
          }
          return Behavior.same();
        }),
      );

      await _pumpAll(kit);

      final f1 = kit.system.askAsync(worker, _ComputeReq(1));
      final f2 = kit.system.askAsync(worker, _ComputeReq(2));
      final f3 = kit.system.askAsync(worker, _ComputeReq(3));

      await _pumpAll(kit);

      final results = await Future.wait([f1, f2, f3]);
      expect(results, [101, 102, 103]);
      expect(kit.system.activeActorCount, 1);
    });

    test(
        '4. During: abrupt environment exit triggers DeathWatch and fails in-flight ask',
        () async {
      final adapter = InMemoryHostAdapter();
      final terminationReasons = <TerminationReason>[];

      final worker = kit.system.spawnIsolated<_WorkerMsg>(
        'AbruptExitWorker',
        adapter: adapter,
        (ctx) => Behavior((_) => Behavior.same()), // Never replies
      );

      kit.system.onTerminated(worker, (_, reason) {
        terminationReasons.add(reason);
      });

      await Future<void>.delayed(Duration.zero);
      kit.flush();

      final pendingAsk = kit.system.askAsync(
        worker,
        _ComputeReq(10),
        timeout: const Duration(seconds: 10),
      );
      kit.flush();

      // Simulate abrupt container termination (like Isolate.kill / tab crash)
      adapter.simulateAbruptExit(StateError('Container killed'));
      await Future<void>.delayed(Duration.zero);
      kit.flush();

      await expectLater(pendingAsk, throwsA(isA<StateError>()));
      expect(terminationReasons, hasLength(1));
      expect(terminationReasons.single, isA<Crashed>());
      expect(kit.system.activeActorCount, 0);
    });

    test(
        '5. During: crash propagates Crashed reason to DeathWatch and allows clean respawn',
        () async {
      var bootAttempt = 0;

      ActorRef<_WorkerMsg> spawnWorker() {
        return kit.system.spawnIsolated<_WorkerMsg>(
          'RespawnableIsolated#${bootAttempt + 1}',
          adapter: InMemoryHostAdapter(scheduler: kit.scheduler),
          (innerCtx) {
            bootAttempt++;
            final attempt = bootAttempt;
            return Behavior((msg) {
              switch (msg) {
                case _CrashCmd():
                  throw StateError('Crash on attempt #$attempt');
                case _ComputeReq(:final value):
                  msg.reply(innerCtx, value + attempt);
                default:
                  break;
              }
              return Behavior.same();
            });
          },
        );
      }

      final firstWorker = spawnWorker();
      final terminationReasons = <TerminationReason>[];
      kit.system.onTerminated(firstWorker, (_, reason) {
        terminationReasons.add(reason);
      });

      await _pumpAll(kit);
      expect(bootAttempt, 1);

      // Crash attempt #1 -> DeathWatch receives Crashed
      kit.system.send(firstWorker, _CrashCmd());
      await _pumpAll(kit);

      expect(terminationReasons, hasLength(1));
      expect(terminationReasons.single, isA<Crashed>());
      expect(kit.system.activeActorCount, 0);

      // Respawn attempt #2 -> clean isolated state
      final secondWorker = spawnWorker();
      await _pumpAll(kit);

      final resFuture = kit.system.askAsync(secondWorker, _ComputeReq(10));
      await _pumpAll(kit);

      expect(bootAttempt, 2);
      expect(await resFuture, 12);
    });

    // =========================================================================
    // AFTER: Graceful self-stop, idempotent cleanup, and late messages
    // =========================================================================

    test(
        '6. After: graceful self-stop inside worker stops proxy cleanly without crash',
        () async {
      final adapter = InMemoryHostAdapter(scheduler: kit.scheduler);
      final terminationReasons = <TerminationReason>[];

      final worker = kit.system.spawnIsolated<_WorkerMsg>(
        'GracefulWorker',
        adapter: adapter,
        (ctx) => Behavior((msg) {
          if (msg is _StopSelfCmd) {
            return Behavior.stopped();
          }
          return Behavior.same();
        }),
      );

      kit.system.onTerminated(worker, (_, reason) {
        terminationReasons.add(reason);
      });

      await Future<void>.delayed(Duration.zero);
      kit.flush();

      kit.system.send(worker, _StopSelfCmd());
      kit.flush();
      await Future<void>.delayed(Duration.zero);
      kit.flush();

      expect(terminationReasons, [isA<StoppedGracefully>()]);
      expect(adapter.isKilled, isTrue);
      expect(kit.system.activeActorCount, 0);
    });

    test(
        '7. After: redundant kill() and late messages after termination are safe no-ops',
        () async {
      final adapter = InMemoryHostAdapter();

      final worker = kit.system.spawnIsolated<_WorkerMsg>(
        'IdempotentWorker',
        adapter: adapter,
        (ctx) => Behavior((_) => Behavior.same()),
      );

      await Future<void>.delayed(Duration.zero);
      kit.flush();

      kit.system.stop(worker);
      kit.flush();
      await Future<void>.delayed(Duration.zero);

      // Redundant kills and late sends must not throw or leak
      await adapter.kill();
      await adapter.kill();
      kit.system.send(worker, _NotifyCmd('late_message'));
      kit.flush();

      expect(adapter.isKilled, isTrue);
      expect(kit.system.activeActorCount, 0);
    });
  });
}

Future<void> _pumpAll(ActorTestKit kit) async {
  for (var i = 0; i < 10; i++) {
    kit.flush();
    kit.advanceTime(Duration.zero);
    await Future<void>.delayed(const Duration(milliseconds: 2));
  }
  kit.flush();
}
