import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/extensions/task_coordinator.dart';

Future<void> main() async {
  final system = ActorSystem(onLog: print);

  await _runSearchSwitchLatest(system);
  await _runPaymentDropMutex(system);
  await _runSequentialEnqueue(system);

  system.terminateAll();
}

// ============================================================================
// 1. switchLatest: Debounced search + cancellation of stale responses
// ============================================================================

Future<void> _runSearchSwitchLatest(ActorSystem system) async {
  print('--- 1. TaskCoordinatorStrategy.switchLatest (Search) ---');

  var attempt = 0;

  Future<List<String>> searchApi(String query, AbortSignal signal) async {
    final reqId = ++attempt;
    final delay = reqId == 1
        ? const Duration(milliseconds: 250) // #1 ("da") is slow
        : const Duration(milliseconds: 40); // #2 ("dart") & #3 ("da") are fast

    print(
        '  [API] Request #$reqId ("$query") started (takes ${delay.inMilliseconds}ms)');
    await Future<void>.delayed(delay);

    if (signal.isAborted) {
      print(
          '  [API] Request #$reqId ("$query") finished late, already aborted');
    } else {
      print('  [API] Request #$reqId ("$query") completed');
    }
    return ['${query}_1', '${query}_2'];
  }

  final search = system.spawnTaskCoordinator<String, List<String>>(
    'SearchCoordinator',
    strategy: TaskCoordinatorStrategy.switchLatest(),
    debounce: const Duration(milliseconds: 50),
    task: searchApi,
    onDone: (results, query) {
      print('  [UI] Screen updated for "$query": $results');
    },
  );

  print('[User] Types "da"');
  search.trigger('da');
  await Future<void>.delayed(const Duration(milliseconds: 80));

  print('[User] Types "dart"');
  search.trigger('dart');
  await Future<void>.delayed(const Duration(milliseconds: 120));

  print('[User] Deletes "rt" -> back to "da"');
  search.trigger('da');
  await Future<void>.delayed(const Duration(milliseconds: 350));

  await Future<void>.delayed(Duration(milliseconds: 200));
  search.stop();
}

// ============================================================================
// 2. drop: Double-submit protection (async mutex while payment is in flight)
// ============================================================================

Future<void> _runPaymentDropMutex(ActorSystem system) async {
  print('\n--- 2. TaskCoordinatorStrategy.drop (Payment Mutex) ---');

  final done = Completer<void>();
  var gatewayCalls = 0;

  final payment = system.spawnTaskCoordinator<String, String>(
    'PaymentCoordinator',
    strategy: TaskCoordinatorStrategy.drop(),
    task: (orderId, _) async {
      final callId = ++gatewayCalls;
      print('  [Gateway] Call #$callId charging $orderId (takes 150ms)...');
      await Future<void>.delayed(const Duration(milliseconds: 150));
      print('  [Gateway] Call #$callId finished');
      return 'RECEIPT-$orderId';
    },
    onDone: (receipt, orderId) {
      print(
          '  [UI] Payment succeeded for $orderId -> $receipt (unlocking button)');
      if (!done.isCompleted) done.complete();
    },
    onDropped: (orderId) {
      print('  [UI] Tap ignored for $orderId (payment already in progress)');
    },
  );

  print('[User] Taps "Pay" (tap #1)');
  payment.trigger('ORDER-42');

  await Future<void>.delayed(const Duration(milliseconds: 30));
  print('[User] Taps "Pay" again while loading (tap #2)');
  payment.trigger('ORDER-42');

  await Future<void>.delayed(const Duration(milliseconds: 30));
  print('[User] Taps "Pay" third time while loading (tap #3)');
  payment.trigger('ORDER-42');

  await done.future;

  // Next tap after completion goes through normally
  final secondDone = Completer<void>();
  final nextPayment = system.spawnTaskCoordinator<String, String>(
    'NextPaymentCoordinator',
    strategy: TaskCoordinatorStrategy.drop(),
    task: (orderId, _) async {
      print('  [Gateway] Charging $orderId (takes 40ms)...');
      await Future<void>.delayed(const Duration(milliseconds: 40));
      return 'RECEIPT-$orderId';
    },
    onDone: (receipt, orderId) {
      print('  [UI] Payment succeeded for $orderId -> $receipt');
      if (!secondDone.isCompleted) secondDone.complete();
    },
  );

  print('[User] Taps "Pay" for new order ORDER-43');
  nextPayment.trigger('ORDER-43');
  await secondDone.future;

  await Future<void>.delayed(Duration(milliseconds: 200));
  payment.stop();
  nextPayment.stop();
}

// ============================================================================
// 3. enqueue: Sequential FIFO execution without dropping any trigger
// ============================================================================

Future<void> _runSequentialEnqueue(ActorSystem system) async {
  print(
      '\n--- 3. TaskCoordinatorStrategy.enqueue (Bounded Queue + dropNew) ---');

  final done = Completer<void>();

  final syncQueue =
      system.spawnTaskCoordinator<(String name, int delayMs), String>(
    'SyncCoordinator',
    strategy: TaskCoordinatorStrategy.enqueue(
      bufferCapacity: 2,
      overflowPolicy: TaskOverflowPolicy.dropNew,
    ),
    task: (step, _) async {
      final (name, delayMs) = step;
      print('  [Worker] Started "$name" (takes ${delayMs}ms)');
      await Future<void>.delayed(Duration(milliseconds: delayMs));
      print('  [Worker] Finished "$name"');
      return 'synced($name)';
    },
    onDone: (status, step) {
      final (name, _) = step;
      print('  [UI] Confirmed "$name" -> $status');
      if (name == 'step-3' && !done.isCompleted) {
        done.complete();
      }
    },
    onDropped: (step) {
      final (name, _) = step;
      print('  [Queue] Dropped "$name" (buffer capacity 2 exceeded)');
    },
  );

  print('[App] Enqueues "step-1", "step-2", "step-3", "step-4" (capacity=2)');
  syncQueue.trigger(('step-1', 120)); // starts immediately
  syncQueue.trigger(('step-2', 30)); // queued [1/2]
  syncQueue.trigger(('step-3', 30)); // queued [2/2]
  syncQueue.trigger(('step-4', 30)); // overflow -> dropped via onDropped

  await done.future;

  await Future<void>.delayed(Duration(milliseconds: 200));
  syncQueue.stop();
}

typedef Item = ({String name, int ms});

Future<void> processItem(Item item) async {
  print('Start: ${item.name} (${item.ms} ms)');
  await Future<void>.delayed(Duration(milliseconds: item.ms));
  print('Done: ${item.name} (${item.ms} ms)');
}
