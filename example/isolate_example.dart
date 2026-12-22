import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor.dart';
import 'package:actor_runtime/extensions/isolate_worker.dart';

Future<void> main() async {
  final system = ActorSystem(onLog: (log) => print('  $log'));

  await _runActorIsolateExample(system);
  await _runWorkerFacadeExample(system);

  system.terminateAll();
}

// ---------------------------------------------------------------------------
// Shared CPU-bound computation executed inside the worker isolate.
// ---------------------------------------------------------------------------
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

// ---------------------------------------------------------------------------
// Approach A: Full Actor Bridge via [spawnInIsolate].
// ---------------------------------------------------------------------------
sealed class HeavyMathMsg {}

final class ComputePrimeCount extends HeavyMathMsg {
  final int maxNumber;
  final ActorRef<int> replyTo;

  ComputePrimeCount(this.maxNumber, this.replyTo);
}

Behavior<HeavyMathMsg> createHeavyMathActor(ActorContext<HeavyMathMsg> ctx) {
  return Behavior((msg) {
    if (msg is ComputePrimeCount) {
      final count = countPrimes(msg.maxNumber);
      ctx.send(msg.replyTo, count);
    }
    return Behavior.same();
  });
}

Future<void> _runActorIsolateExample(ActorSystem system) async {
  print('--- Full Actor Bridge (spawnInIsolate + request) ---');

  final mathActor = system.spawnInIsolate<HeavyMathMsg, int>(
    'MathIsolateActor',
    createHeavyMathActor,
    extractReplyTo: (msg) => msg is ComputePrimeCount ? msg.replyTo : null,
    replaceReplyTo: (msg, bridge) => msg is ComputePrimeCount
        ? ComputePrimeCount(msg.maxNumber, bridge)
        : msg,
  );

  final heartbeat = Timer.periodic(const Duration(milliseconds: 75), (t) {
    print('[Main Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  final done = Completer<void>();
  system.request<HeavyMathMsg, int>(
    mathActor,
    (replyTo) => ComputePrimeCount(3000000, replyTo),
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

// ---------------------------------------------------------------------------
// Approach B: Event-Driven Worker Facade via [spawnIsolateWorker].
// ---------------------------------------------------------------------------
Future<void> _runWorkerFacadeExample(ActorSystem system) async {
  print('\n--- IsolateWorker Facade (spawnIsolateWorker + execute) ---');

  final worker = system.spawnIsolateWorker<int, int>(
    'MathIsolateWorker',
    countPrimes,
  );

  final heartbeat = Timer.periodic(const Duration(milliseconds: 75), (t) {
    print('[Main Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  final done = Completer<void>();
  worker.execute(
    3000000,
    timeout: const Duration(seconds: 5),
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
