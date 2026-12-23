import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor.dart';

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
    // 1. Event-driven callback style (`system.request`) -> returns `int`
    print('[Main] 1. Sending ComputePrimeCount via system.request...');
    final firstDone = Completer<void>();
    system.request<HeavyMathMsg, int>(
      mathActor,
      (replyTo) => ComputePrimeCount(3000000, replyTo),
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
    final cachedCount = await system.askAsync<HeavyMathMsg, int>(
      mathActor,
      (replyTo) => ComputePrimeCount(3000000, replyTo),
      timeout: const Duration(seconds: 5),
    );
    print('[Main]    -> Cached primes: $cachedCount');

    // 3. Different response type (`String`) on the same isolate actor
    print('[Main] 3. Querying GetCacheSummary via system.askAsync...');
    final summary = await system.askAsync<HeavyMathMsg, String>(
      mathActor,
      GetCacheSummary.new,
      timeout: const Duration(seconds: 5),
    );
    print('[Main]    -> Actor state summary: $summary');

    // 4. Fire-and-forget (`system.send`) without replyTo
    print('[Main] 4. Sending ClearCache via system.send...');
    system.send(mathActor, ClearCache());

    final afterClear = await system.askAsync<HeavyMathMsg, String>(
      mathActor,
      GetCacheSummary.new,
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
    if (n < 2) return false;
    for (var i = 2; i * i <= n; i++) {
      if (n % i == 0) return false;
    }
    return true;
  }

  return Behavior<HeavyMathMsg>((msg) {
    switch (msg) {
      case ComputePrimeCount(:final maxNumber, :final replyTo):
        final nextRequests = requestCount + 1;
        final cached = cache[maxNumber];
        if (cached != null) {
          ctx.send(replyTo, cached);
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

        ctx.send(replyTo, count);
        return createHeavyMathActor(
          ctx,
          cache: <int, int>{...cache, maxNumber: count},
          requestCount: nextRequests,
        );

      case GetCacheSummary(:final replyTo):
        final summary =
            'totalRequests=$requestCount, cachedKeys=${cache.keys.toList()}';
        ctx.send(replyTo, summary);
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
final class ClearCache extends HeavyMathMsg {
  @override
  ActorRef<Object?>? get replyTo => null;

  @override
  ClearCache copyWith(ActorRef<Object?> replyTo) => this;
}

/// Request returning an [int] (number of primes).
final class ComputePrimeCount extends HeavyMathMsg {
  final int maxNumber;

  @override
  final ActorRef<int> replyTo;

  ComputePrimeCount(this.maxNumber, this.replyTo);

  @override
  ComputePrimeCount copyWith(ActorRef<Object?> replyTo) =>
      ComputePrimeCount(maxNumber, replyTo.castTo());
}

/// Request returning a [String] (human-readable cache summary).
final class GetCacheSummary extends HeavyMathMsg {
  @override
  final ActorRef<String> replyTo;

  GetCacheSummary(this.replyTo);

  @override
  GetCacheSummary copyWith(ActorRef<Object?> replyTo) =>
      GetCacheSummary(replyTo.castTo());
}

sealed class HeavyMathMsg implements IsolateMessage<HeavyMathMsg> {}
