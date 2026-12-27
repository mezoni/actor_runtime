import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_worker.dart';
import 'package:test/test.dart';

void main() {
  group('IsolateWorker (Before / During / After)', () {
    late ActorSystem system;

    setUp(() {
      system = ActorSystem();
    });

    tearDown(() {
      system.terminateAll();
    });

    test(
        '1. During: executes CPU-bound task in isolate without blocking host event loop and cleans up automatically',
        () async {
      var ticks = 0;
      final heartbeat = Timer.periodic(
        const Duration(milliseconds: 20),
        (_) => ticks++,
      );

      final done = Completer<int>();
      system.spawnIsolateWorker<int, int>(
        'MathWorker',
        150000,
        _countPrimes,
        timeout: const Duration(seconds: 5),
        onDone: done.complete,
        onError: done.completeError,
      );

      final primeCount = await done.future;
      heartbeat.cancel();

      expect(primeCount, 13848);
      expect(ticks, greaterThan(0));

      // Verify proxy actor terminated automatically after delivering result
      await pumpEventQueue();
      expect(
        system.activeActors.where((a) => a.name == 'MathWorker'),
        isEmpty,
      );
    });

    test(
        '2. During: executes asynchronous Future-returning tasks and concurrent independent workers',
        () async {
      const inputs = <int>[10, 100, 1000, 5000];
      final futures = inputs.map((n) {
        final completer = Completer<int>();
        system.spawnIsolateWorker<int, int>(
          'AsyncMathWorker_$n',
          n,
          (value) async {
            await Future<void>.delayed(const Duration(milliseconds: 10));
            return _countPrimes(value);
          },
          timeout: const Duration(seconds: 5),
          onDone: completer.complete,
          onError: completer.completeError,
        );
        return completer.future;
      }).toList();

      final results = await Future.wait(futures);
      expect(results, [4, 25, 168, 669]);
    });

    test(
        '3. During: propagates synchronous and asynchronous exceptions with stack traces to onError',
        () async {
      final syncErrorCompleter = Completer<(Object, StackTrace)>();
      system.spawnIsolateWorker<int, int>(
        'SyncFailingWorker',
        -5,
        (n) {
          if (n < 0) {
            throw ArgumentError.value(n, 'n', 'Must be non-negative');
          }
          return n * 2;
        },
        timeout: const Duration(seconds: 5),
        onDone: (_) => fail('Expected onError to be called'),
        onError: (err, st) => syncErrorCompleter.complete((err, st)),
      );

      final (syncError, syncStack) = await syncErrorCompleter.future;
      expect(syncError, isA<ArgumentError>());
      expect(syncStack.toString(), isNotEmpty);

      final asyncErrorCompleter = Completer<(Object, StackTrace)>();
      system.spawnIsolateWorker<int, int>(
        'AsyncFailingWorker',
        -1,
        (n) async {
          await Future<void>.delayed(const Duration(milliseconds: 5));
          throw StateError('Async failure for $n');
        },
        timeout: const Duration(seconds: 5),
        onDone: (_) => fail('Expected onError to be called'),
        onError: (err, st) => asyncErrorCompleter.complete((err, st)),
      );

      final (asyncError, asyncStack) = await asyncErrorCompleter.future;
      expect(asyncError, isA<StateError>());
      expect(asyncStack.toString(), isNotEmpty);
    });

    test(
        '4. During: invokes onError with TimeoutException when worker exceeds timeout',
        () async {
      final errorCompleter = Completer<Object>();
      final worker = system.spawnIsolateWorker<int, int>(
        'SlowWorker',
        1,
        (n) {
          final sw = Stopwatch()..start();
          while (sw.elapsedMilliseconds < 250) {}
          return n;
        },
        timeout: const Duration(milliseconds: 50),
        onDone: (_) => fail('Expected timeout'),
        onError: (err, _) => errorCompleter.complete(err),
      );

      expect(await errorCompleter.future, isA<TimeoutException>());
      worker.stop();
    });

    test(
        '5. After: calling stop() aborts in-flight worker, invokes onError, and is idempotent',
        () async {
      final resultCompleter = Completer<Object?>();
      final worker = system.spawnIsolateWorker<int, int>(
        'StoppedWorker',
        5,
        (steps) {
          for (var i = 0; i < steps; i++) {
            final sw = Stopwatch()..start();
            while (sw.elapsedMilliseconds < 100) {}
          }
          return steps;
        },
        timeout: const Duration(seconds: 5),
        onDone: (_) => resultCompleter.complete(null),
        onError: (err, _) => resultCompleter.complete(err),
      );

      worker.stop();
      worker.stop(); // Idempotent redundant stop

      expect(await resultCompleter.future, isA<StateError>());
      await pumpEventQueue();
      expect(
        system.activeActors.where((a) => a.name == 'StoppedWorker'),
        isEmpty,
      );
    });
  });
}

int _countPrimes(int maxNumber) {
  if (maxNumber < 2) return 0;

  var count = 0;
  for (var n = 2; n <= maxNumber; n++) {
    var isPrime = true;
    for (var i = 2; i * i <= n; i++) {
      if (n % i == 0) {
        isPrime = false;
        break;
      }
    }
    if (isPrime) count++;
  }
  return count;
}
