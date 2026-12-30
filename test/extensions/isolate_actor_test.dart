import 'dart:async';
import 'dart:isolate';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor.dart';
import 'package:test/test.dart';

void main() {
  group('spawnInIsolate', () {
    late ActorSystem system;

    setUp(() {
      system = ActorSystem();
    });

    tearDown(() {
      system.terminateAll();
    });

    test(
      'runs in a separate physical Isolate and preserves state across polymorphic messages',
      () async {
        final counterRef = system.spawnInIsolate<_CounterMsg>(
          'StatefulCounterIsolate',
          _counterActor,
        );

        // Buffered while isolate boots.
        system.send(counterRef, _Add(10));
        system.send(counterRef, _Add(25));

        final totalDone = Completer<int>();
        system.ask(
          counterRef,
          _GetTotal(),
          timeout: const Duration(seconds: 5),
          onDone: totalDone.complete,
          onError: totalDone.completeError,
        );

        final labelDone = Completer<String>();
        system.ask(
          counterRef,
          _GetLabel(),
          timeout: const Duration(seconds: 5),
          onDone: labelDone.complete,
          onError: labelDone.completeError,
        );

        final hashDone = Completer<int>();
        system.ask(
          counterRef,
          _GetIsolateHash(),
          timeout: const Duration(seconds: 5),
          onDone: hashDone.complete,
          onError: hashDone.completeError,
        );

        expect(await totalDone.future, 35);
        expect(await labelDone.future, 'total=35');
        expect(await hashDone.future, isNot(equals(Isolate.current.hashCode)));

        system.stop(counterRef);
      },
    );

    test(
      'propagates graceful self-stop from isolate to host proxy actor',
      () async {
        final workerRef = system.spawnInIsolate<_CounterMsg>(
          'SelfStoppingIsolate',
          _counterActor,
        );

        final terminatedFuture = _watchUntilTerminated(system, workerRef);
        system.send(workerRef, _StopSelf());

        final reason = await terminatedFuture;
        expect(reason, isA<TerminationReason>());
        expect(system.activeActors, isNot(contains(workerRef)));
      },
    );

    test(
      'propagates graceful self-stop from isolate to host proxy actor without crashing',
      () async {
        final workerRef = system.spawnInIsolate<_CounterMsg>(
          'SelfStoppingIsolate',
          _counterActor,
        );

        final terminatedFuture = _watchUntilTerminated(system, workerRef);
        system.send(workerRef, _StopSelf());

        final reason = await terminatedFuture;
        expect(reason, isNot(isA<Crashed>()));
        expect(system.activeActors, isNot(contains(workerRef)));
      },
    );

    test(
      'cleans up temporary reply port safely if caller stops before worker replies',
      () async {
        final workerRef = system.spawnInIsolate<_CounterMsg>(
          'CallerStopIsolate',
          _counterActor,
        );

        final shortLivedCaller = system.spawn<int>(
          'ShortLivedCaller',
          (ctx) {
            ctx.ask(
              workerRef,
              _GetTotal(),
              timeout: const Duration(seconds: 5),
              onDone: (_) {},
              onError: (_, __) {},
            );
            return Behavior.same();
          },
        );

        system.stop(shortLivedCaller);

        // Subsequent requests on the same isolate continue working normally
        final reply = await system.askAsync<_CounterMsg, int>(
          workerRef,
          _GetTotal(),
          timeout: const Duration(seconds: 5),
        );
        expect(reply, 0);
      },
    );
  });

  group('spawnInIsolate error & exit handling', () {
    late ActorSystem system;

    setUp(() {
      system = ActorSystem();
    });

    tearDown(() {
      system.terminateAll();
    });

    test('propagates typed sendable exception as Crashed', () async {
      final workerRef = system.spawnInIsolate<_CounterMsg>(
        'TypedCrashIsolate',
        _counterActor,
      );

      final terminatedFuture = _watchUntilTerminated(system, workerRef);
      system.send(workerRef, _CrashTyped());

      final reason = await terminatedFuture;
      expect(reason, isA<Crashed>());
      final error = (reason as Crashed).error;
      expect(error, isA<ArgumentError>());
      expect((error as ArgumentError).message, 'Simulated typed crash');
    });

    test('wraps unsendable error in RemoteError', () async {
      final workerRef = system.spawnInIsolate<_CounterMsg>(
        'UnsendableCrashIsolate',
        _counterActor,
      );

      final terminatedFuture = _watchUntilTerminated(system, workerRef);
      system.send(workerRef, _CrashUnsendable());

      final reason = await terminatedFuture;
      expect(reason, isA<Crashed>());
      expect((reason as Crashed).error, isA<RemoteError>());
    });

    test(
      'catches uncaught async errors inside isolate as RemoteError',
      () async {
        final workerRef = system.spawnInIsolate<_CounterMsg>(
          'AsyncCrashIsolate',
          _counterActor,
        );

        final terminatedFuture = _watchUntilTerminated(system, workerRef);
        system.send(workerRef, _CrashAsync());

        final reason = await terminatedFuture;
        expect(reason, isA<Crashed>());
        final error = (reason as Crashed).error;
        expect(error, isA<RemoteError>());
        expect(error.toString(), contains('Async boom'));
      },
    );

    test(
      'fails with RemoteError if isolate exits unexpectedly without completing',
      () async {
        final workerRef = system.spawnInIsolate<_CounterMsg>(
          'KilledIsolate',
          _counterActor,
        );

        final terminatedFuture = _watchUntilTerminated(system, workerRef);
        system.send(workerRef, _KillIsolate());

        final reason = await terminatedFuture;
        expect(reason, isA<Crashed>());
        final error = (reason as Crashed).error;
        expect(error, isA<RemoteError>());
        expect(
          error.toString(),
          contains('exited unexpectedly without completing'),
        );
      },
    );
  });

  group('IsolateActor replyError & null replies', () {
    late ActorSystem system;

    setUp(() {
      system = ActorSystem();
    });

    tearDown(() {
      system.terminateAll();
    });

    test(
      '1. DURING: propagates typed replyError across isolate boundary without crashing worker',
      () async {
        final workerRef = system.spawnInIsolate<_CounterMsg>(
          'IsolateReplyError',
          _counterActor,
        );

        system.send(workerRef, _Add(10));

        await expectLater(
          system.askAsync(
            workerRef,
            _SubtractWithLimit(25),
            timeout: const Duration(seconds: 5),
          ),
          throwsA(
            isA<ArgumentError>().having(
              (e) => e.message,
              'message',
              'Insufficient total',
            ),
          ),
        );

        final remaining = await system.askAsync(
          workerRef,
          _SubtractWithLimit(4),
          timeout: const Duration(seconds: 5),
        );
        expect(remaining, 6);
      },
    );

    test(
      '2. DURING: supports ActorContext.ask with replyError and void/null replies across isolate boundary',
      () async {
        final workerRef = system.spawnInIsolate<_CounterMsg>(
          'IsolateContextAsk',
          _counterActor,
        );

        final results = <Object?>[];
        final done = Completer<void>();

        final caller = system.spawn<String>(
          'HostCaller',
          (ctx) => Behavior((cmd) {
            if (cmd == 'run') {
              ctx.ask<_CounterMsg, void>(
                workerRef,
                _PingVoid(),
                timeout: const Duration(seconds: 5),
                onDone: (_) {
                  results.add('void_ok');
                  ctx.ask<_CounterMsg, int>(
                    workerRef,
                    _SubtractWithLimit(5),
                    timeout: const Duration(seconds: 5),
                    onDone: (_) => results.add('unexpected_ok'),
                    onError: (err, _) {
                      results.add(err);
                      if (!done.isCompleted) {
                        done.complete();
                      }
                    },
                  );
                },
                onError: (err, st) {
                  if (!done.isCompleted) {
                    done.completeError(err, st);
                  }
                },
              );
            }
            return Behavior.same();
          }),
        );

        system.send(caller, 'run');

        await done.future.timeout(const Duration(seconds: 5000000000));

        expect(results, hasLength(2));
        expect(results[0], 'void_ok');
        expect(results[1], isA<ArgumentError>());
      },
    );

    test(
      '2. DURING: supports ActorContext.ask with replyError and void/null replies across isolate boundary',
      () async {
        final workerRef = system.spawnInIsolate<_CounterMsg>(
          'IsolateContextAsk',
          _counterActor,
        );

        final results = <Object?>[];
        final done = Completer<void>();

        final caller = system.spawn<String>(
          'HostCaller',
          (ctx) => Behavior((cmd) {
            if (cmd == 'run') {
              ctx.ask(
                workerRef,
                _PingVoid(),
                timeout: const Duration(seconds: 5),
                onDone: (_) {
                  results.add('void_ok');
                  ctx.ask<_CounterMsg, int>(
                    workerRef,
                    _SubtractWithLimit(5),
                    timeout: const Duration(seconds: 5),
                    onDone: (_) => results.add('unexpected_ok'),
                    onError: (err, _) {
                      results.add(err);
                      if (!done.isCompleted) {
                        done.complete();
                      }
                    },
                  );
                },
                onError: (err, _) {
                  results.add(err);
                  done.completeError(err);
                },
              );
            }
            return Behavior.same();
          }),
        );

        system.send(caller, 'run');
        await done.future.timeout(const Duration(seconds: 5));

        expect(results, hasLength(2));
        expect(results[0], 'void_ok');
        expect(results[1], isA<ArgumentError>());
      },
    );
  });
}

Behavior<_CounterMsg> _counterActor(
  ActorContext<_CounterMsg> ctx, [
  int total = 0,
]) {
  return Behavior<_CounterMsg>((msg) {
    switch (msg) {
      case _Add(:final delta):
        return _counterActor(ctx, total + delta);

      case _GetTotal():
        msg.reply(ctx, total);
        return Behavior.same();

      case _GetLabel():
        msg.reply(ctx, 'total=$total');
        return Behavior.same();

      case _GetIsolateHash():
        msg.reply(ctx, Isolate.current.hashCode);
        return Behavior.same();

      case _CrashTyped():
        throw ArgumentError.value(total, 'total', 'Simulated typed crash');

      case _CrashUnsendable():
        final unsendablePort = ReceivePort();
        throw ArgumentError.value(unsendablePort, 'port');

      case _CrashAsync():
        unawaited(
          Future<void>.delayed(
            const Duration(milliseconds: 10),
            () => throw StateError('Async boom'),
          ),
        );
        return Behavior.same();

      case _KillIsolate():
        Isolate.current.kill(priority: Isolate.immediate);
        return Behavior.same();

      case _StopSelf():
        return Behavior.stopped();

      case _SubtractWithLimit(:final amount):
        if (total < amount) {
          msg.replyError(
            ctx,
            ArgumentError.value(amount, 'amount', 'Insufficient total'),
          );
          return Behavior.same();
        }
        final next = total - amount;
        msg.reply(ctx, next);
        return _counterActor(ctx, next);

      case _PingVoid():
        msg.reply(ctx, null);
        return Behavior.same();
    }
  });
}

Future<TerminationReason> _watchUntilTerminated(
  ActorSystem system,
  AnyActorRef target,
) {
  final completer = Completer<TerminationReason>();
  system.spawn<String>(
    'Watcher_${identityHashCode(completer)}',
    (ctx) {
      ctx.watch(
        target: target,
        onTerminated: (terminated) {
          if (!completer.isCompleted) {
            completer.complete(terminated.reason);
          }
          return 'done';
        },
      );

      return Behavior<String>((_) => Behavior.stopped());
    },
  );
  return completer.future.timeout(const Duration(seconds: 5));
}

final class _Add extends _CounterMsg with MessageEnvelope<_CounterMsg, void> {
  final int delta;
  _Add(this.delta);
}

sealed class _CounterMsg implements IMessageEnvelope {}

final class _CrashAsync extends _CounterMsg
    with MessageEnvelope<_CounterMsg, void> {}

final class _CrashTyped extends _CounterMsg
    with MessageEnvelope<_CounterMsg, void> {}

final class _CrashUnsendable extends _CounterMsg
    with MessageEnvelope<_CounterMsg, void> {}

final class _GetIsolateHash extends _CounterMsg
    with MessageEnvelope<_CounterMsg, int> {}

final class _GetLabel extends _CounterMsg
    with MessageEnvelope<_CounterMsg, String> {}

final class _GetTotal extends _CounterMsg
    with MessageEnvelope<_CounterMsg, int> {}

final class _KillIsolate extends _CounterMsg
    with MessageEnvelope<_CounterMsg, void> {}

final class _PingVoid extends _CounterMsg
    with MessageEnvelope<_CounterMsg, void> {}

final class _StopSelf extends _CounterMsg
    with MessageEnvelope<_CounterMsg, void> {}

final class _SubtractWithLimit extends _CounterMsg
    with MessageEnvelope<_CounterMsg, int> {
  final int amount;
  _SubtractWithLimit(this.amount);
}
