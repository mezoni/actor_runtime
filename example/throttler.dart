import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/throttler.dart';

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  // Target worker simulating an SMS/Push gateway with a strict rate limit
  final notificationWorker = system.spawn<String>('NotificationGateway', (ctx) {
    return Behavior((notification) {
      final elapsed = ctx.system.now.inMilliseconds;
      print('[+${elapsed.toString().padLeft(3)} ms] Dispatched: $notification');
      return Behavior.same();
    });
  });

  // Rate limit: allow at most 2 notifications every 100ms
  final throttledGateway = system.spawnThrottler<String>(
    'NotificationRateLimiter',
    target: notificationWorker,
    maxMessages: 2,
    perDuration: const Duration(milliseconds: 100),
    bufferCapacity: 10,
  );

  // Wave 1 (t = 0ms): Burst 5 notifications
  // - #1, #2 dispatch immediately (~0ms)
  // - #3, #4 dispatch at ~100ms
  // - #5 dispatches at ~200ms
  print('--- Wave 1: Burst of 5 ---');
  for (var i = 1; i <= 5; i++) {
    system.send(throttledGateway, 'Wave 1 - Push #$i');
  }

  // Wait 350ms so the queue drains completely and tokens replenish
  await Future<void>.delayed(const Duration(milliseconds: 350));

  // Wave 2 (t = ~350ms): After an idle pause, quota is full again—
  // the first 2 messages dispatch immediately without waiting
  print('\n--- Wave 2: After idle pause ---');
  for (var i = 1; i <= 3; i++) {
    system.send(throttledGateway, 'Wave 2 - Push #$i');
  }

  await Future<void>.delayed(const Duration(milliseconds: 200));
  system.terminateAll();
}
