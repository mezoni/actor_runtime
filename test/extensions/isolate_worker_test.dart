import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_worker.dart';
import 'package:test/test.dart';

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

void main() {
  group('IsolateWorker', () {
    late ActorSystem system;

    setUp(() {
      system = ActorSystem();
    });

    tearDown(() {
      system.terminateAll();
    });

    test('executes CPU-bound work in isolate without blocking host event loop',
        () async {
      final worker = system.spawnIsolateWorker<int, int>(
        'MathWorker',
        _countPrimes,
      );

      var ticks = 0;
      final heartbeat = Timer.periodic(
        const Duration(milliseconds: 20),
        (_) => ticks++,
      );

      final done = Completer<int>();
      worker.execute(
        150000,
        timeout: const Duration(seconds: 5),
        onDone: done.complete,
        onError: done.completeError,
      );

      final primeCount = await done.future;
      heartbeat.cancel();
      worker.stop();

      expect(primeCount, 13848);
      expect(ticks, greaterThan(0));
    });

    test(
        'buffers multiple sequential requests while isolate boots and reuses worker',
        () async {
      final worker = system.spawnIsolateWorker<int, int>(
        'ReusableMathWorker',
        _countPrimes,
      );

      const inputs = <int>[10, 100, 1000, 5000];
      final futures = inputs.map((n) {
        final completer = Completer<int>();
        worker.execute(
          n,
          timeout: const Duration(seconds: 5),
          onDone: completer.complete,
          onError: completer.completeError,
        );
        return completer.future;
      }).toList();

      final results = await Future.wait(futures);
      worker.stop();

      expect(results, [4, 25, 168, 669]);
    });

    test(
        'propagates synchronous exceptions from handler to onError and keeps worker alive',
        () async {
      final worker = system.spawnIsolateWorker<int, int>(
        'FailingWorker',
        (n) {
          if (n < 0) {
            throw ArgumentError.value(n, 'n', 'Must be non-negative');
          }
          return n * 2;
        },
      );

      final errorCompleter = Completer<(Object, StackTrace)>();
      worker.execute(
        -5,
        timeout: const Duration(seconds: 5),
        onDone: (_) => fail('Expected onError to be called'),
        onError: (err, st) => errorCompleter.complete((err, st)),
      );

      final (error, stackTrace) = await errorCompleter.future;
      expect(error, isA<ArgumentError>());
      expect(stackTrace.toString(), isNotEmpty);

      // Verify worker actor survived the caught handler exception and processes next message.
      final recoveryCompleter = Completer<int>();
      worker.execute(
        21,
        timeout: const Duration(seconds: 5),
        onDone: recoveryCompleter.complete,
        onError: recoveryCompleter.completeError,
      );

      expect(await recoveryCompleter.future, 42);
      worker.stop();
    });

    test('invokes onError with TimeoutException when worker exceeds timeout',
        () async {
      final worker = system.spawnIsolateWorker<int, int>(
        'SlowWorker',
        (n) {
          // Busy-wait to simulate slow CPU computation without async/Future.
          final sw = Stopwatch()..start();
          while (sw.elapsedMilliseconds < 250) {}
          return n;
        },
      );

      final errorCompleter = Completer<Object>();
      worker.execute(
        1,
        timeout: const Duration(milliseconds: 50),
        onDone: (_) => fail('Expected timeout'),
        onError: (err, _) => errorCompleter.complete(err),
      );

      expect(await errorCompleter.future, isA<TimeoutException>());
      worker.stop();
    });

    test('invokes onError when worker is stopped before replying', () async {
      final worker = system.spawnIsolateWorker<int, int>(
        'StoppedWorker',
        (n) {
          final sw = Stopwatch()..start();
          while (sw.elapsedMilliseconds < 150) {}
          return n;
        },
      );

      final errorCompleter = Completer<Object>();
      worker.execute(
        1,
        timeout: const Duration(seconds: 5),
        onDone: (_) => fail('Expected failure after stop'),
        onError: (err, _) => errorCompleter.complete(err),
      );

      // Give isolate time to receive and start processing, then stop the worker.
      await Future<void>.delayed(const Duration(milliseconds: 30));
      worker.stop();

      expect(await errorCompleter.future, isA<StateError>());
    });
  });
}
