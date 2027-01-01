import 'dart:async';
import 'dart:isolate';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/extensions/isolate_worker.dart';

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  await _runComputeExample();
  print('\n--------------------------------------------------\n');
  await _runWorkerFacadeExample(system);

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}

String _steppedComputation(int steps) {
  for (var step = 1; step <= steps; step++) {
    final sw = Stopwatch()..start();
    while (sw.elapsed < const Duration(milliseconds: 400)) {}
    print('[Isolate] step $step/$steps');
  }
  print('[Isolate] Done');
  return 'Completed $steps steps';
}

Future<void> _runComputeExample() async {
  print('--- 1. Isolate.run() / compute() (Unstoppable) ---');

  final abortController = AbortController();
  final startedAt = DateTime.now();

  abortController.signal.listen((e) {
    final elapsed = DateTime.now().difference(startedAt).inMilliseconds;
    print(
        '[Main Thread] Aborted ($e) at ${elapsed}ms -> cannot stop Isolate.run()');
  });

  final abortTimer = Timer(const Duration(milliseconds: 1000), () {
    final elapsed = DateTime.now().difference(startedAt).inMilliseconds;
    print('[Main Thread] Triggering abort at ${elapsed}ms...');
    abortController.abort();
  });

  final result = await Isolate.run(() => _steppedComputation(5));
  abortTimer.cancel();

  print('[Main Thread] Result: $result');
}

Future<void> _runWorkerFacadeExample(ActorSystem system) async {
  print('--- 2. IsolateWorker (Hard Stop via AbortSignal) ---');

  final abortController = AbortController();
  final startedAt = DateTime.now();
  final done = Completer<void>();

  final abortTimer = Timer(const Duration(milliseconds: 1000), () {
    final elapsed = DateTime.now().difference(startedAt).inMilliseconds;
    print('[Main Thread] Triggering abort at ${elapsed}ms...');
    abortController.abort();
  });

  final worker = system.spawnIsolateWorker(
    'SteppedIsolateWorker',
    5,
    _steppedComputation,
    timeout: const Duration(seconds: 5),
    onDone: (result) {
      abortTimer.cancel();
      print('[Main Thread] Result: $result');
      if (!done.isCompleted) done.complete();
    },
    onError: (error, _) {
      abortTimer.cancel();
      print('[Main Thread] Worker failed: $error');
      if (!done.isCompleted) done.complete();
    },
  );

  abortController.signal.listen((e) {
    final elapsed = DateTime.now().difference(startedAt).inMilliseconds;
    print('[Main Thread] Aborted ($e) at ${elapsed}ms -> stopping worker');
    worker.stop();
  });

  await done.future;

  // Wait 1200ms to prove steps 4..5 never run
  await Future<void>.delayed(const Duration(milliseconds: 1200));
  print('[Main Thread] Exit.');
}
