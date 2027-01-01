import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor.dart';

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  final mathActor = system.spawnInIsolate<HeavyMathMsg>(
    'MathIsolateActor',
    createHeavyMathActor,
  );

  final heartbeat = Timer.periodic(const Duration(milliseconds: 150), (t) {
    print('[Main UI Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  try {
    // 1. Event-driven callback style (`system.ask`) -> returns `int`
    print('[Main] 1. Sending ComputePrimeCount via system.ask...');
    final firstDone = Completer<void>();
    system.ask(
      mathActor,
      ComputePrimeCount(3000000),
      timeout: const Duration(seconds: 5),
      onDone: (primeCount) {
        print('[Main]    -> Computed primes: $primeCount');
        firstDone.complete();
      },
      onError: (error, _) {
        print('[Main]    -> Error: $error');
        firstDone.complete();
      },
    );
    await firstDone.future;

    // 2. Future/async style (`system.askAsync`) -> returns `int` (from cache)
    print('[Main] 2. Sending same ComputePrimeCount via system.askAsync...');
    final cachedCount = await system.askAsync(
      mathActor,
      ComputePrimeCount(3000000),
      timeout: const Duration(seconds: 5),
    );
    print('[Main]    -> Cached primes: $cachedCount');

    // 3. Different response type (`String`) on the same isolate actor
    print('[Main] 3. Querying GetCacheSummary via system.askAsync...');
    final summary = await system.askAsync(
      mathActor,
      GetCacheSummary(),
      timeout: const Duration(seconds: 5),
    );
    print('[Main]    -> Actor state summary: $summary');

    // 4. Fire-and-forget (`system.send`) without replyTo
    print('[Main] 4. Sending ClearCache via system.send...');
    system.send(mathActor, ClearCache());

    final afterClear = await system.askAsync(
      mathActor,
      GetCacheSummary(),
      timeout: const Duration(seconds: 5),
    );
    print('[Main]    -> After reset: $afterClear');
  } finally {
    heartbeat.cancel();
    system.stop(mathActor);

    await Future<void>.delayed(Duration(milliseconds: 200));
    system.terminateAll();
  }
}

/// Stateful actor running on a dedicated isolate.
Behavior<HeavyMathMsg> createHeavyMathActor(ActorContext<HeavyMathMsg> ctx) {
  final logger = ctx.logger;
  final cache = <int, int>{};
  var requestCount = 0;

  bool isPrime(int n) {
    if (n < 2) {
      return false;
    }

    for (var i = 2; i * i <= n; i++) {
      if (n % i == 0) {
        return false;
      }
    }

    return true;
  }

  return Behavior<HeavyMathMsg>((msg) {
    final env = ctx.envelope;
    switch (msg) {
      case ComputePrimeCount(:final maxNumber):
        requestCount++;
        final cached = cache[maxNumber];
        if (cached != null) {
          env.reply(msg, cached);
          return Behavior.same();
        }

        var count = 0;
        for (var i = 2; i <= maxNumber; i++) {
          if (isPrime(i)) count++;
        }

        cache[maxNumber] = count;
        env.reply(msg, count);
        return Behavior.same();

      case GetCacheSummary():
        final summary =
            'totalRequests=$requestCount, cachedKeys=${cache.keys.toList()}';
        env.reply(msg, summary);
        return Behavior.same();

      case ClearCache():
        cache.clear();
        requestCount = 0;
        logger.logInfo(
          'MathIsolateActor',
          'Cache cleared.',
        );
        return Behavior.same();
    }
  });
}

/// Fire-and-forget command (`tell`): resets actor state without a reply.
final class ClearCache extends HeavyMathMsg {}

/// Request returning an [int] (number of primes).
final class ComputePrimeCount extends HeavyMathMsg
    implements Ask<HeavyMathMsg, int> {
  final int maxNumber;

  ComputePrimeCount(this.maxNumber);
}

/// Request returning a [String] (human-readable cache summary).
final class GetCacheSummary extends HeavyMathMsg
    implements Ask<HeavyMathMsg, String> {}

sealed class HeavyMathMsg {}
