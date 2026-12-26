import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor_old.dart';

Future<void> main() async {
  final system = ActorSystem(onLog: (log) => print('  $log'));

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
    system.terminateAll();
  }
}

/// Stateful actor running on a dedicated isolate.
Behavior<HeavyMathMsg> createHeavyMathActor(
  ActorContext<HeavyMathMsg> ctx, {
  Map<int, int> cache = const <int, int>{},
  int requestCount = 0,
}) {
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
    switch (msg) {
      case ComputePrimeCount(:final maxNumber):
        final nextRequests = requestCount + 1;
        final cached = cache[maxNumber];
        if (cached != null) {
          msg.reply(ctx, cached);
          return createHeavyMathActor(
            ctx,
            cache: cache,
            requestCount: nextRequests,
          );
        }

        var count = 0;
        for (var i = 2; i <= maxNumber; i++) {
          if (isPrime(i)) count++;
        }

        msg.reply(ctx, count);
        return createHeavyMathActor(
          ctx,
          cache: <int, int>{...cache, maxNumber: count},
          requestCount: nextRequests,
        );

      case GetCacheSummary():
        final summary =
            'totalRequests=$requestCount, cachedKeys=${cache.keys.toList()}';
        msg.reply(ctx, summary);
        return Behavior.same();

      case ClearCache():
        ctx.system.log('[MathIsolateActor] Cache cleared.');
        return createHeavyMathActor(
          ctx,
          cache: const <int, int>{},
          requestCount: 0,
        );
    }
  });
}

/// Fire-and-forget command (`tell`): resets actor state without a reply.
final class ClearCache extends HeavyMathMsg
    with MessageEnvelope<HeavyMathMsg, void> {}

/// Request returning an [int] (number of primes).
final class ComputePrimeCount extends HeavyMathMsg
    with MessageEnvelope<HeavyMathMsg, int> {
  final int maxNumber;

  ComputePrimeCount(this.maxNumber);
}

/// Request returning a [String] (human-readable cache summary).
final class GetCacheSummary extends HeavyMathMsg
    with MessageEnvelope<HeavyMathMsg, String> {}

sealed class HeavyMathMsg implements IMessageEnvelope {}
