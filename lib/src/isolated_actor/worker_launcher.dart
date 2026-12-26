import 'dart:async';

import 'lifecycle_monitor.dart';
import 'worker_adapters.dart';

final class LaunchedWorker {
  final LifecycleMonitor monitor;

  LaunchedWorker._(this.monitor);

  void send(Object? payload) {
    monitor.sendData(payload);
  }

  Future<void> stop({
    Duration gracePeriod = const Duration(milliseconds: 200),
  }) {
    return monitor.stop(gracePeriod: gracePeriod);
  }

  Future<void> kill() {
    return monitor.kill();
  }
}

final class WorkerLauncher {
  final HostAdapter _adapter;

  const WorkerLauncher(this._adapter);

  LaunchedWorker launch<Init>({
    required IsolatedEntryPoint<Init> entryPoint,
    required Init init,
    required LifecycleObserver observer,
  }) {
    final monitor = LifecycleMonitor(
      observer: observer,
      forceKillEnvironment: _adapter.kill,
    );

    unawaited(
      _startAdapter(
        monitor: monitor,
        entryPoint: entryPoint,
        init: init,
      ),
    );

    return LaunchedWorker._(monitor);
  }

  Future<void> _startAdapter<Init>({
    required LifecycleMonitor monitor,
    required IsolatedEntryPoint<Init> entryPoint,
    required Init init,
  }) async {
    try {
      await _adapter.launch<Init>(
        entryPoint: entryPoint,
        init: init,
        onChannelReady: monitor.attachChannel,
        onEnvironmentFailed: monitor.notifyEnvironmentFailed,
      );
    } catch (error, stackTrace) {
      monitor.notifyEnvironmentFailed(error, stackTrace);
    }
  }
}
