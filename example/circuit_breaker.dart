import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/circuit_breaker.dart';

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);

  final breaker = CircuitBreaker.spawn(
    system,
    name: 'PaymentGatewayBreaker',
    maxFailures: 2,
    resetTimeout: const Duration(milliseconds: 300),
    onStateChange: (from, to) {
      print('[StateChange] ${from.name} -> ${to.name}');
    },
  );

  var gatewayHealthy = false;
  var attempt = 0;

  Future<String> chargePayment() async {
    attempt++;
    if (!gatewayHealthy) {
      throw StateError('Payment gateway 503 (attempt #$attempt)');
    }
    return 'RECEIPT-#$attempt';
  }

  // 1. Two consecutive failures trip the breaker: Closed -> Open
  for (var i = 0; i < 2; i++) {
    try {
      await breaker.executeAsync(
        chargePayment,
        timeout: const Duration(seconds: 5),
      );
      // CircuitBreakerOpenException or StateError is expected when rejecting calls.
      // ignore: avoid_catching_errors
    } on StateError catch (e) {
      print('Call failed: $e');
    }
  }

  // 2. While Open, calls fail fast without invoking chargePayment()
  try {
    await breaker.executeAsync(
      chargePayment,
      timeout: const Duration(seconds: 5),
    );
  } on CircuitBreakerOpenException catch (e) {
    print('Fast-failed: $e');
  }

  // 3. Wait for resetTimeout -> breaker transitions to HalfOpen
  await Future<void>.delayed(const Duration(milliseconds: 350));

  // 4. Trial call succeeds -> breaker recovers back to Closed
  gatewayHealthy = true;
  final receipt = await breaker.executeAsync(
    chargePayment,
    timeout: const Duration(seconds: 5),
  );
  print('Recovered! Result: $receipt');

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}
