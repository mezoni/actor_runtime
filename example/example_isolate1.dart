import 'dart:async';
import 'dart:isolate';

import 'package:actor_runtime/src/isolated_actor/isolate_host_adapter.dart';
import 'package:actor_runtime/src/isolated_actor/lifecycle_monitor.dart';
import 'package:actor_runtime/src/isolated_actor/worker_adapters.dart';
import 'package:actor_runtime/src/isolated_actor/worker_launcher.dart';

Future<void> main() async {
  print('[Host #${Isolate.current.hashCode}] Launching worker...');

  final observer = _ConsoleObserver();
  final launcher = WorkerLauncher(IsolateHostAdapter(debugName: 'MathWorker'));

  final worker = launcher.launch<int>(
    entryPoint: _mathWorkerEntry,
    init: 10,
    observer: observer,
  );

  worker.send(5);
  worker.send(42);

  await Future<void>.delayed(const Duration(milliseconds: 100));

  await worker.stop();
  await observer.done.future;
}

void _mathWorkerEntry(WorkerEnvironment env, int multiplier) {
  print('[Worker #${Isolate.current.hashCode}] Initializing (x$multiplier)...');

  env.channel.onData((payload) {
    if (payload is int) {
      final result = payload * multiplier;
      env.channel.sendData('Result for $payload = $result');
    } else if (payload == 'crash') {
      throw StateError('Simulated worker failure!');
    }
  });

  env.onStop(() {
    print('[Worker #${Isolate.current.hashCode}] Cleaning up resources...');
  });

  env.notifyStarted();
}

final class _ConsoleObserver implements LifecycleObserver {
  final Completer<void> done = Completer<void>();

  @override
  void onCrashed(Object error, StackTrace stackTrace) {
    print('[Host] Monitor reported: worker CRASHED -> $error');
    if (!done.isCompleted) done.complete();
  }

  @override
  void onData(Object? payload) {
    print('[Host] Received from worker: $payload');
  }

  @override
  void onStarted() {
    print('[Host] Monitor reported: worker STARTED');
  }

  @override
  void onStopped() {
    print('[Host] Monitor reported: worker STOPPED gracefully');
    if (!done.isCompleted) done.complete();
  }
}
