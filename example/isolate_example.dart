import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor.dart';
import 'package:actor_runtime/extensions/isolate_worker.dart';

Future<void> main() async {
  final system = ActorSystem(onLog: (String log) => print('  $log'));

  await _runActorIsolateExample(system);
  await _runWorkerFacadeExample(system);

  system.terminateAll();
}

/// Shared CPU-bound computation executed inside the worker isolate.
int countPrimes(int maxNumber) {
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

Behavior<HeavyMathMsg> createHeavyMathActor(ActorContext<HeavyMathMsg> ctx) {
  return Behavior<HeavyMathMsg>((HeavyMathMsg msg) {
    switch (msg) {
      case ComputePrimeCount(:final maxNumber, :final replyTo):
        final count = countPrimes(maxNumber);
        ctx.send(replyTo, count);
    }
    return Behavior.same();
  });
}

Future<void> _runActorIsolateExample(ActorSystem system) async {
  print('--- Full Actor Bridge (spawnInIsolate + request) ---');

  final mathActor = system.spawnInIsolate<HeavyMathMsg>(
    'MathIsolateActor',
    createHeavyMathActor,
  );

  final heartbeat = Timer.periodic(const Duration(milliseconds: 75), (Timer t) {
    print('[Main Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  final done = Completer<void>();
  system.request<HeavyMathMsg, int>(
    mathActor,
    (ActorRef<int> replyTo) => ComputePrimeCount(3000000, replyTo),
    timeout: const Duration(seconds: 5),
    onDone: (int primeCount) {
      heartbeat.cancel();
      print('[Main Thread] Actor result: $primeCount primes found.');
      done.complete();
    },
    onError: (Object error, StackTrace _) {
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

  final worker = system.spawnIsolateWorker<int, int>(
    'MathIsolateWorker',
    countPrimes,
  );

  final heartbeat = Timer.periodic(const Duration(milliseconds: 75), (Timer t) {
    print('[Main Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  final done = Completer<void>();
  worker.execute(
    3000000,
    timeout: const Duration(seconds: 5),
    onDone: (int primeCount) {
      heartbeat.cancel();
      print('[Main Thread] Worker result: $primeCount primes found.');
      done.complete();
    },
    onError: (Object error, StackTrace _) {
      heartbeat.cancel();
      print('[Main Thread] Worker failed: $error');
      done.complete();
    },
  );

  await done.future;
  worker.stop();
}

final class ComputePrimeCount extends HeavyMathMsg {
  final int maxNumber;

  @override
  final ActorRef<int> replyTo;

  ComputePrimeCount(this.maxNumber, this.replyTo);

  @override
  ComputePrimeCount copyWith(ActorRef<Object?> replyTo) =>
      ComputePrimeCount(maxNumber, replyTo.castTo());
}

sealed class HeavyMathMsg implements IsolateMessage<HeavyMathMsg> {}
