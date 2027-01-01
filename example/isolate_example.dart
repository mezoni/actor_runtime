import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor.dart';
import 'package:actor_runtime/extensions/isolate_worker.dart';

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  await _runActorIsolateExample(system);
  await _runWorkerFacadeExample(system);

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}

/// Shared CPU-bound computation executed inside the worker isolate.
int countPrimes(int maxNumber) {
  if (maxNumber < 2) {
    return 0;
  }

  var count = 0;
  for (var n = 2; n <= maxNumber; n++) {
    var isPrime = true;
    for (var i = 2; i * i <= n; i++) {
      if (n % i == 0) {
        isPrime = false;
        break;
      }
    }

    if (isPrime) {
      count++;
    }
  }

  return count;
}

Behavior<HeavyMathMsg> createHeavyMathActor(ActorContext<HeavyMathMsg> ctx) {
  return Behavior<HeavyMathMsg>((msg) {
    final env = ctx.envelope;
    switch (msg) {
      case ComputePrimeCount(:final maxNumber):
        final count = countPrimes(maxNumber);
        env.reply(msg, count);
    }
    return Behavior.same();
  });
}

Future<void> _runActorIsolateExample(ActorSystem system) async {
  print('--- Full Actor Bridge (spawnInIsolate + ask) ---');

  final mathActor = system.spawnInIsolate<HeavyMathMsg>(
    'MathIsolateActor',
    createHeavyMathActor,
  );

  final heartbeat = Timer.periodic(const Duration(milliseconds: 75), (t) {
    print('[Main Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  final done = Completer<void>();
  system.ask(
    mathActor,
    ComputePrimeCount(3000000),
    timeout: const Duration(seconds: 5),
    onDone: (primeCount) {
      heartbeat.cancel();
      print('[Main Thread] Actor result: $primeCount primes found.');
      done.complete();
    },
    onError: (error, _) {
      heartbeat.cancel();
      print('[Main Thread] Actor failed: $error');
      done.complete();
    },
  );

  await done.future;
  system.stop(mathActor);
}

Future<void> _runWorkerFacadeExample(ActorSystem system) async {
  print('\n--- IsolateWorker Facade (spawnIsolateWorker + execute) ---');

  final heartbeat = Timer.periodic(const Duration(milliseconds: 150), (t) {
    print('[Main Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  final done = Completer<void>();
  final worker = system.spawnIsolateWorker(
    'MathIsolateWorker',
    3000000,
    timeout: const Duration(seconds: 5),
    countPrimes,
    onDone: (primeCount) {
      heartbeat.cancel();
      print('[Main Thread] Worker result: $primeCount primes found.');
      done.complete();
    },
    onError: (error, _) {
      heartbeat.cancel();
      print('[Main Thread] Worker failed: $error');
      done.complete();
    },
  );

  await done.future;
  worker.stop();
}

final class ComputePrimeCount extends HeavyMathMsg
    implements Ask<HeavyMathMsg, int> {
  final int maxNumber;

  ComputePrimeCount(this.maxNumber);
}

sealed class HeavyMathMsg {}
