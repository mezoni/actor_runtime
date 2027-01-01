import 'dart:async';
import 'dart:math';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/supervision.dart';
import 'package:test/test.dart';

void main() {
  group('Supervision & Exponential Backoff', () {
    test('1. Immediate RestartStrategy respawns child and preserves proxy ref',
        () async {
      final system = ActorSystem();
      addTearDown(() {
        system.terminateAll();
        expect(system.activeActorCount, 0);
      });

      var generation = 0;

      final service = system.spawnSupervised<_CmdReq>(
        'Service',
        strategy: const RestartStrategy(maxRestarts: 2),
        (ctx) {
          final myGen = ++generation;
          return Behavior((msg) {
            final env = ctx.envelope;
            if (msg.cmd == 'boom') {
              throw StateError('Crash in gen $myGen');
            }
            env.reply(msg, 'gen$myGen:${msg.cmd}');
            return Behavior.same();
          });
        },
      );

      final res1 = await system.askAsync<_CmdReq, String>(
        service,
        _CmdReq('hello'),
        timeout: const Duration(seconds: 5),
      );
      expect(res1, 'gen1:hello');

      await expectLater(
        system.askAsync(
          service,
          _CmdReq('boom'),
          timeout: const Duration(milliseconds: 50),
        ),
        throwsA(isA<TimeoutException>()),
      );

      final res2 = await system.askAsync(
        service,
        _CmdReq('after_crash'),
        timeout: const Duration(seconds: 5),
      );
      expect(res2, 'gen2:after_crash');
    });

    test(
        '2. BackoffRestartStrategy delays restart, stashes messages, and stops on maxRestarts',
        () {
      final kit = ActorTestKit();
      addTearDown(() {
        kit.system.terminateAll();
        expect(kit.system.activeActorCount, 0);
      });

      final probe = kit.createProbe<String>('Client');
      final watcher = kit.createProbe<String>('Watcher');
      var generation = 0;

      final service = kit.system.spawnSupervised<String>(
        'BackoffService',
        random: Random(0),
        strategy: const BackoffRestartStrategy(
          minBackoff: Duration(milliseconds: 100),
          maxBackoff: Duration(milliseconds: 400),
          randomFactor: 0.0,
          maxRestarts: 2,
          resetAfter: Duration(seconds: 5),
        ),
        (ctx) {
          final myGen = ++generation;
          return Behavior((msg) {
            if (msg == 'boom') throw StateError('Fail #$myGen');
            ctx.send(probe.ref, 'gen$myGen:$msg');
            return Behavior.same();
          });
        },
      );
      watcher.watch(service);

      // Crash #1 -> schedules restart in 100ms
      kit.system.send(service, 'boom');
      kit.flush();
      expect(generation, 1);

      // Message sent during backoff window is stashed (not delivered yet)
      kit.system.send(service, 'stashed_msg');
      kit.advanceTime(const Duration(milliseconds: 50));
      probe.expectNoMessage();

      // At 100ms -> gen 2 spawns and flushes 'stashed_msg'
      kit.advanceTime(const Duration(milliseconds: 50));
      expect(generation, 2);
      expect(probe.expectMessage<String>(), 'gen2:stashed_msg');

      // Crash #2 -> schedules restart in 200ms (100ms * 2^1)
      kit.system.send(service, 'boom');
      kit.flush();
      kit.advanceTime(const Duration(milliseconds: 200));
      expect(generation, 3);

      // Crash #3 -> exceeds maxRestarts (2), supervisor stops itself
      kit.system.send(service, 'boom');
      kit.flush();
      watcher.expectTerminated(service);
    });

    test('3. Graceful child stop terminates supervisor without restarting', () {
      final kit = ActorTestKit();
      addTearDown(() {
        kit.system.terminateAll();
        expect(kit.system.activeActorCount, 0);
      });

      final watcher = kit.createProbe<String>('Watcher');
      var boots = 0;

      final service = kit.system.spawnSupervised<String>(
        'StoppableService',
        strategy: const RestartStrategy(),
        (ctx) {
          boots++;
          return Behavior((msg) {
            if (msg == 'quit') return Behavior.stopped();
            return Behavior.same();
          });
        },
      );
      watcher.watch(service);

      kit.system.send(service, 'quit');
      kit.flush();

      expect(boots, 1);
      watcher.expectTerminated(service);
    });

    test(
        '4. [BUG REPRO] Multiple messages during backoff must not loop infinitely',
        () {
      final kit = ActorTestKit();
      addTearDown(() {
        kit.system.terminateAll();
        expect(kit.system.activeActorCount, 0);
      });

      final probe = kit.createProbe<String>('Client');
      var generation = 0;

      final service = kit.system.spawnSupervised<String>(
        'BackoffService',
        random: Random(0),
        strategy: const BackoffRestartStrategy(
          minBackoff: Duration(milliseconds: 100),
          maxBackoff: Duration(milliseconds: 400),
          randomFactor: 0.0,
        ),
        (ctx) {
          final myGen = ++generation;
          return Behavior((msg) {
            if (msg == 'boom') throw StateError('Fail #$myGen');
            ctx.send(probe.ref, 'gen$myGen:$msg');
            return Behavior.same();
          });
        },
      );

      // Crash #1 -> уходим в restartingState на 100ms
      kit.system.send(service, 'boom');
      kit.flush();
      expect(generation, 1);

      // Шлём ДВА сообщения во время backoff-окна:
      // На текущем коде 'msg_1' и 'msg_2' начинают бесконечно выталкивать друг друга в self!
      kit.system.send(service, 'msg_1');
      kit.system.send(service, 'msg_2');

      kit.advanceTime(const Duration(milliseconds: 50));
      probe.expectNoMessage();

      kit.advanceTime(const Duration(milliseconds: 50));
      expect(generation, 2);
      expect(probe.expectMessage<String>(), 'gen2:msg_1');
      expect(probe.expectMessage<String>(), 'gen2:msg_2');
    });

    test(
        '5. [BUG REPRO] Stale _ResetBackoffTick must not reset backoff counter after second crash',
        () {
      final kit = ActorTestKit();
      addTearDown(() {
        kit.system.terminateAll();
        expect(kit.system.activeActorCount, 0);
      });

      var generation = 0;

      final service = kit.system.spawnSupervised<String>(
        'BackoffService',
        random: Random(0),
        strategy: const BackoffRestartStrategy(
          minBackoff: Duration(seconds: 1),
          maxBackoff: Duration(seconds: 10),
          randomFactor: 0.0,
          resetAfter: Duration(seconds: 5),
        ),
        (ctx) {
          generation++;
          return Behavior((msg) {
            if (msg == 'boom') throw StateError('Fail');
            return Behavior.same();
          });
        },
      );
      expect(generation, 1);

      kit.system.send(service, 'boom');
      kit.flush();

      kit.advanceTime(const Duration(seconds: 1));
      expect(generation, 2);

      kit.advanceTime(const Duration(seconds: 2));
      kit.system.send(service, 'boom');
      kit.flush();

      kit.advanceTime(const Duration(seconds: 2));
      expect(generation, 3);

      kit.advanceTime(const Duration(seconds: 1));

      kit.system.send(service, 'boom');
      kit.flush();

      kit.advanceTime(const Duration(seconds: 2));
      expect(generation, 3);

      kit.advanceTime(const Duration(seconds: 2));
      expect(generation, 4);
    });

    test(
        '6. EscalateStrategy propagates child crash to parent supervisor and triggers subtree restart',
        () {
      final kit = ActorTestKit();
      addTearDown(kit.disposeAndVerify);

      final probe = kit.createProbe<String>('Client');
      final watcher = kit.createProbe<String>('Watcher');
      var workerGeneration = 0;

      // Top-level supervisor restarts the entire middle tier upon escalation
      final rootSupervisor = kit.system.spawnSupervised<String>(
        'RootSupervisor',
        strategy: const RestartStrategy(maxRestarts: 2),
        (rootCtx) {
          Crashed? escalatedCrash;

          // Middle-tier supervisor delegates failures upward via EscalateStrategy
          final childSupervisor = rootCtx.spawnSupervised<String>(
            'ChildSupervisor',
            strategy: const EscalateStrategy(),
            (childCtx) {
              final myGen = ++workerGeneration;
              return Behavior((msg) {
                if (msg == 'boom') {
                  throw StateError('Fatal worker error in gen $myGen');
                }
                childCtx.send(probe.ref, 'gen$myGen:$msg');
                return Behavior.same();
              });
            },
          );

          // Watch childSupervisor and forward termination as a regular message to self
          rootCtx.watch<String>(
            target: childSupervisor,
            onTerminated: (signal) {
              if (signal.reason case final Crashed crash) {
                escalatedCrash = crash;
              }
              return '__child_terminated__';
            },
          );

          return Behavior((msg) {
            if (msg == '__child_terminated__') {
              final crash = escalatedCrash;
              if (crash != null) {
                Error.throwWithStackTrace(crash.error, crash.stackTrace);
              }
              return Behavior.stopped();
            }

            rootCtx.send(childSupervisor, msg);
            return Behavior.same();
          });
        },
      );

      watcher.watch(rootSupervisor);

      // 1. Normal execution in gen 1
      kit.system.send(rootSupervisor, 'ping');
      kit.flush();
      expect(probe.expectMessage<String>(), 'gen1:ping');

      // 2. Worker crashes -> ChildSupervisor escalates -> RootSupervisor restarts subtree
      kit.system.send(rootSupervisor, 'boom');
      kit.flush();

      expect(workerGeneration, 2);
      watcher.expectNotTerminated(rootSupervisor);

      // 3. New generation handles subsequent messages cleanly
      kit.system.send(rootSupervisor, 'pong');
      kit.flush();
      expect(probe.expectMessage<String>(), 'gen2:pong');
    });

    test('7. Before: validates strategy and stashCapacity arguments', () {
      final kit = ActorTestKit();
      addTearDown(kit.disposeAndVerify);

      Behavior<String> noopFactory(ActorContext<String> ctx) => Behavior.same();

      expect(
        () => kit.system.spawnSupervised<String>(
          'BadStash',
          noopFactory,
          stashCapacity: 0,
        ),
        throwsArgumentError,
      );
      expect(
        () => kit.system.spawnSupervised<String>(
          'BadMaxRestarts',
          noopFactory,
          strategy: const RestartStrategy(maxRestarts: 0),
        ),
        throwsArgumentError,
      );
      expect(
        () => kit.system.spawnSupervised<String>(
          'BadWindow',
          noopFactory,
          strategy: const RestartStrategy(withinTimeRange: Duration.zero),
        ),
        throwsArgumentError,
      );
      expect(
        () => kit.system.spawnSupervised<String>(
          'BadBackoff',
          noopFactory,
          strategy: const BackoffRestartStrategy(
            minBackoff: Duration(seconds: 5),
            maxBackoff: Duration(seconds: 1),
          ),
        ),
        throwsArgumentError,
      );
    });

    test(
        '8. During: StopStrategy halts immediately and RestartStrategy enforces sliding window',
        () {
      final kit = ActorTestKit();
      addTearDown(kit.disposeAndVerify);

      final watcher = kit.createProbe<String>('Watcher');

      // A. StopStrategy
      final stopSup = kit.system.spawnSupervised<String>(
        'StopWorker',
        strategy: const StopStrategy(),
        (ctx) => Behavior((msg) {
          if (msg == 'boom') throw StateError('stop');
          return Behavior.same();
        }),
      );
      watcher.watch(stopSup);
      kit.system.send(stopSup, 'boom');
      kit.flush();
      watcher.expectTerminated(stopSup);

      // B. RestartStrategy sliding window (maxRestarts: 2 in 10s)
      final windowSup = kit.system.spawnSupervised<String>(
        'WindowWorker',
        strategy: const RestartStrategy(
          maxRestarts: 2,
          withinTimeRange: Duration(seconds: 10),
        ),
        (ctx) => Behavior((msg) {
          if (msg == 'boom') throw StateError('window');
          return Behavior.same();
        }),
      );
      watcher.watch(windowSup);

      kit.system.send(windowSup, 'boom'); // Crash #1 at t=0s
      kit.flush();
      kit.advanceTime(const Duration(seconds: 4));
      kit.system.send(windowSup, 'boom'); // Crash #2 at t=4s
      kit.flush();
      kit.advanceTime(const Duration(seconds: 4));
      kit.system.send(windowSup, 'boom'); // Crash #3 at t=8s -> exceeds limit
      kit.flush();

      watcher.expectTerminated(windowSup);
    });

    test(
        '9. After: stopping supervisor during backoff cancels pending restart timer without DeadLetters',
        () {
      final kit = ActorTestKit();
      addTearDown(kit.disposeAndVerify);

      final watcher = kit.createProbe<String>('Watcher');

      final sup = kit.system.spawnSupervised<String>(
        'CancelledBackoffWorker',
        strategy: const BackoffRestartStrategy(
          minBackoff: Duration(seconds: 5),
          randomFactor: 0.0,
        ),
        (ctx) => Behavior((msg) {
          if (msg == 'boom') throw StateError('fail');
          return Behavior.same();
        }),
      );
      watcher.watch(sup);

      // Crash -> schedules 5s backoff timer
      kit.system.send(sup, 'boom');
      kit.flush();

      // Stop supervisor before 5s elapses
      kit.system.stop(sup);
      kit.flush();
      watcher.expectTerminated(sup);

      kit.logs.clear();
      kit.advanceTime(const Duration(seconds: 6));
      expect(kit.logs.where((l) => l.contains('[DeadLetter]')), isEmpty);
    });

    test(
        '10. During (Backoff): crashes supervisor with StateError when stashCapacity is exceeded',
        () {
      final kit = ActorTestKit();
      addTearDown(kit.disposeAndVerify);

      final watcher = kit.createProbe<String>('Watcher');
      final service = kit.system.spawnSupervised<String>(
        'BoundedService',
        stashCapacity: 2,
        strategy: const BackoffRestartStrategy(
          minBackoff: Duration(seconds: 1),
          maxBackoff: Duration(seconds: 5),
        ),
        (ctx) => Behavior((msg) {
          if (msg == 'boom') {
            throw StateError('crash');
          }
          return Behavior.same();
        }),
      );

      watcher.watch(service);

      // Crash the child so the supervisor enters the backoff restarting state.
      kit.system.send(service, 'boom');
      kit.flush();

      // First 2 messages fit within stashCapacity (2).
      kit.system.send(service, 'msg_1');
      kit.system.send(service, 'msg_2');
      kit.flush();

      // 3rd message exceeds stashCapacity and crashes the supervisor.
      kit.system.send(service, 'msg_3');
      kit.flush();

      watcher.expectTerminated(service);
      expect(kit.system.activeActors.contains(service), isFalse);
    });
  });
}

final class _CmdReq implements Ask<_CmdReq, String> {
  final String cmd;

  _CmdReq(this.cmd);
}
