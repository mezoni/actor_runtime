import 'dart:async';

import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/circuit_breaker.dart';
import 'package:test/test.dart';

void main() {
  group('CircuitBreaker (Before / During / After)', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    Future<void> pumpAsyncStep() async {
      kit.flush();
      await Future<void>.delayed(Duration.zero);
      kit.flush();
    }

    test('1. Before: validates arguments and starts in Closed state', () async {
      expect(
        () => CircuitBreaker.spawn(kit.system, maxFailures: 0),
        throwsArgumentError,
      );
      expect(
        () => CircuitBreaker.spawn(
          kit.system,
          resetTimeout: const Duration(milliseconds: -1),
        ),
        throwsArgumentError,
      );

      final breaker = CircuitBreaker.spawn(kit.system);
      final stateFuture = breaker.currentState(const Duration(seconds: 30));
      kit.flush();

      expect(await stateFuture, CircuitState.closed);
    });

    test(
        '2. During: trips after maxFailures, fails fast with accurate cooldown, and recovers via halfOpen trial',
        () async {
      final transitions = <(CircuitState, CircuitState)>[];

      final breaker = CircuitBreaker.spawn(
        kit.system,
        maxFailures: 2,
        resetTimeout: const Duration(milliseconds: 200),
        onStateChange: (from, to) => transitions.add((from, to)),
      );

      var serviceHealthy = false;
      Future<String> unreliableCall() async {
        if (!serviceHealthy) {
          throw StateError('Backend error');
        }
        return 'OK';
      }

      // Failure #1 (Closed -> stays Closed)
      final f1 = breaker.executeAsync(
        unreliableCall,
        timeout: const Duration(seconds: 30),
      );
      final assert1 = expectLater(f1, throwsA(isA<StateError>()));
      await pumpAsyncStep();
      await assert1;

      // Failure #2 (reaches maxFailures=2 -> trips to Open)
      final f2 = breaker.executeAsync(unreliableCall,
          timeout: const Duration(seconds: 30));
      final assert2 = expectLater(f2, throwsA(isA<StateError>()));
      await pumpAsyncStep();
      await assert2;
      expect(transitions.last, (CircuitState.closed, CircuitState.open));

      // Advance 80ms -> remainingCooldown must be 120ms
      kit.advanceTime(const Duration(milliseconds: 80));

      // Call #3 while Open -> fails immediately with CircuitBreakerOpenException
      var executedWhileOpen = false;
      final f3 = breaker.executeAsync(() async {
        executedWhileOpen = true;
        return 'should not run';
      }, timeout: const Duration(seconds: 30));
      final assert3 = expectLater(
        f3,
        throwsA(
          isA<CircuitBreakerOpenException>().having(
            (e) => e.remainingCooldown,
            'remainingCooldown',
            const Duration(milliseconds: 120),
          ),
        ),
      );
      await pumpAsyncStep();
      await assert3;
      expect(executedWhileOpen, isFalse);

      // Advance remaining 120ms -> transitions to HalfOpen
      kit.advanceTime(const Duration(milliseconds: 120));
      expect(transitions.last, (CircuitState.open, CircuitState.halfOpen));

      // Trial call succeeds -> transitions back to Closed
      serviceHealthy = true;
      final f4 = breaker.executeAsync(
        unreliableCall,
        timeout: const Duration(seconds: 30),
      );
      await pumpAsyncStep();
      expect(await f4, 'OK');
      expect(transitions.last, (CircuitState.halfOpen, CircuitState.closed));
    });

    test(
        '3. During (HalfOpen): blocks concurrent calls while trial is in flight and re-opens on trial failure',
        () async {
      final breaker = CircuitBreaker.spawn(
        kit.system,
        maxFailures: 1,
        resetTimeout: const Duration(milliseconds: 100),
      );

      // Trip to Open
      final f1 = breaker.executeAsync<void>(
        () async => throw StateError('down'),
        timeout: const Duration(seconds: 30),
      );
      final assert1 = expectLater(f1, throwsStateError);
      await pumpAsyncStep();
      await assert1;

      // Move to HalfOpen
      kit.advanceTime(const Duration(milliseconds: 100));

      // Start slow trial call
      final trialCompleter = Completer<String>();
      final trialFuture = breaker.executeAsync(
        () => trialCompleter.future,
        timeout: const Duration(seconds: 30),
      );
      kit.flush();

      // Concurrent call while trial is active -> rejected immediately
      final concurrentFuture = breaker.executeAsync(
        () async => 'blocked',
        timeout: const Duration(seconds: 30),
      );
      final assertConcurrent = expectLater(
        concurrentFuture,
        throwsA(isA<CircuitBreakerOpenException>()),
      );
      await pumpAsyncStep();
      await assertConcurrent;

      // Trial fails -> trips immediately back to Open
      trialCompleter.completeError(StateError('trial failed'));
      final assertTrial = expectLater(trialFuture, throwsStateError);
      await pumpAsyncStep();
      await assertTrial;

      final stateFuture = breaker.currentState(const Duration(seconds: 30));
      kit.flush();
      expect(await stateFuture, CircuitState.open);
    });

    test('4. During: synchronous exception inside task() is caught and counted',
        () async {
      final breaker = CircuitBreaker.spawn(
        kit.system,
        maxFailures: 1,
        resetTimeout: const Duration(milliseconds: 100),
      );

      final syncFuture = breaker.executeAsync<int>(
        () => throw FormatException('sync boom'),
        timeout: const Duration(seconds: 30),
      );
      final assertSync = expectLater(syncFuture, throwsFormatException);
      await pumpAsyncStep();
      await assertSync;

      final stateFuture = breaker.currentState(const Duration(seconds: 30));
      kit.flush();
      expect(await stateFuture, CircuitState.open);
    });

    test(
        '5. After: manual reset cancels pending HalfOpen timer so stale timer does not fire early',
        () async {
      final breaker = CircuitBreaker.spawn(
        kit.system,
        maxFailures: 1,
        resetTimeout: const Duration(seconds: 10),
      );

      // t = 0s: Trip to Open (schedules HalfOpen at t = 10s)
      final f1 = breaker.executeAsync<void>(
        () async => throw StateError('fail 1'),
        timeout: const Duration(seconds: 30),
      );
      final assert1 = expectLater(f1, throwsStateError);
      await pumpAsyncStep();
      await assert1;

      // t = 3s: Manual reset -> Closed (cancels t = 10s timer)
      kit.advanceTime(const Duration(seconds: 3));
      breaker.reset();
      kit.flush();

      // t = 8s: Trip to Open again (schedules HalfOpen at t = 18s)
      kit.advanceTime(const Duration(seconds: 5));
      final f2 = breaker.executeAsync<void>(
        () async => throw StateError('fail 2'),
        timeout: const Duration(seconds: 30),
      );
      final assert2 = expectLater(f2, throwsStateError);
      await pumpAsyncStep();
      await assert2;

      // t = 11s: Past old t = 10s timer -> must STILL be Open
      kit.advanceTime(const Duration(seconds: 3));
      final stateAt11s = breaker.currentState(const Duration(seconds: 30));
      kit.flush();
      expect(await stateAt11s, CircuitState.open);

      // t = 18s: New timer fires -> transitions to HalfOpen
      kit.advanceTime(const Duration(seconds: 7));
      final stateAt18s = breaker.currentState(const Duration(seconds: 30));
      kit.flush();
      expect(await stateAt18s, CircuitState.halfOpen);
    });

    test(
        '6. CPS API (breaker.execute): invokes callbacks without Future overhead',
        () async {
      final breaker = CircuitBreaker.spawn(kit.system, maxFailures: 1);

      String? okResult;
      Object? errResult;

      breaker.execute<String>(
        () async => 'cps_ok',
        timeout: const Duration(seconds: 30),
        onDone: (val) => okResult = val,
        onError: (err, _) => errResult = err,
      );
      await pumpAsyncStep();

      expect(okResult, 'cps_ok');
      expect(errResult, isNull);
    });
  });
}
