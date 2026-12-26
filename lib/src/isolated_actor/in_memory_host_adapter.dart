import 'dart:async';

import '../../actors.dart';
import 'duplex_channel.dart';
import 'in_memory_raw_pipe.dart';
import 'in_memory_worker_adapter.dart';
import 'worker_adapters.dart';

final class InMemoryHostAdapter implements HostAdapter {
  final bool deferLaunch;
  final Scheduler scheduler;

  final Completer<void> _launchGate = Completer<void>();
  void Function(Object error, StackTrace stackTrace)? _onEnvironmentFailed;
  InMemoryRawPipe? _hostPipe;
  InMemoryRawPipe? _workerPipe;
  bool _killed = false;

  InMemoryHostAdapter({
    this.deferLaunch = false,
    Scheduler? scheduler,
  }) : scheduler = scheduler ?? DefaultScheduler();

  bool get isKilled => _killed;

  void completePendingLaunch() {
    if (!_launchGate.isCompleted) {
      _launchGate.complete();
    }
  }

  void simulateAbruptExit([Object? error]) {
    if (_killed) {
      return;
    }
    unawaited(kill());
    _onEnvironmentFailed?.call(
      error ?? StateError('Simulated abrupt environment exit'),
      StackTrace.current,
    );
  }

  @override
  Future<void> launch<Init>({
    required IsolatedEntryPoint<Init> entryPoint,
    required Init init,
    required void Function(DuplexChannel channel) onChannelReady,
    required void Function(Object error, StackTrace stackTrace)
        onEnvironmentFailed,
  }) async {
    _onEnvironmentFailed = onEnvironmentFailed;

    if (deferLaunch) {
      await _launchGate.future;
    }

    if (_killed) {
      return;
    }

    final (hostPipe, workerPipe) = InMemoryRawPipe.pair(scheduler);
    _hostPipe = hostPipe;
    _workerPipe = workerPipe;

    onChannelReady(DuplexChannel(hostPipe));

    const workerAdapter = InMemoryWorkerAdapter();
    await workerAdapter.bootstrap<Init>(
      rawBootstrapHandle: workerPipe,
      entryPoint: entryPoint,
      init: init,
    );
  }

  @override
  Future<void> kill() async {
    if (_killed) {
      return;
    }
    _killed = true;
    completePendingLaunch();
    await _hostPipe?.close();
    await _workerPipe?.close();
    _hostPipe = null;
    _workerPipe = null;
  }
}
