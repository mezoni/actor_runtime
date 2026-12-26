import 'dart:async';
import 'dart:collection';

import 'channel_frame.dart';
import 'duplex_channel.dart';

enum WorkerPhase {
  initializing,
  starting,
  running,
  terminated,
}

abstract interface class LifecycleObserver {
  void onStarted();
  void onData(Object? payload);
  void onStopped();
  void onCrashed(Object error, StackTrace stackTrace);
}

final class LifecycleMonitor {
  final LifecycleObserver _observer;
  final Future<void> Function() _forceKillEnvironment;
  final ListQueue<Object?> _pendingOutbound = ListQueue<Object?>();

  WorkerPhase _phase = WorkerPhase.initializing;
  DuplexChannel? _channel;

  LifecycleMonitor({
    required LifecycleObserver observer,
    required Future<void> Function() forceKillEnvironment,
  })  : _observer = observer,
        _forceKillEnvironment = forceKillEnvironment;

  WorkerPhase get phase => _phase;

  void attachChannel(DuplexChannel channel) {
    if (_phase != WorkerPhase.initializing) {
      unawaited(channel.close());
      return;
    }

    _channel = channel;
    _phase = WorkerPhase.starting;
    channel.bind(
      onSystemFrame: _onSystemFrame,
      onData: _onDataFrame,
    );
  }

  void sendData(Object? payload) {
    switch (_phase) {
      case WorkerPhase.initializing:
      case WorkerPhase.starting:
        _pendingOutbound.addLast(payload);
      case WorkerPhase.running:
        _channel?.sendData(payload);
      case WorkerPhase.terminated:
        break;
    }
  }

  Future<void> stop({
    Duration gracePeriod = const Duration(milliseconds: 200),
  }) async {
    if (_phase == WorkerPhase.terminated) {
      return;
    }

    final channel = _channel;
    if (channel != null && _phase == WorkerPhase.running) {
      channel.sendSystem(const StopSystemFrame());
      await Future<void>.delayed(gracePeriod);
    }

    await _terminateGracefully();
  }

  Future<void> kill() async {
    await _terminateGracefully();
  }

  void notifyEnvironmentFailed(Object error, StackTrace stackTrace) {
    _terminateWithCrash(error, stackTrace);
  }

  void _onSystemFrame(SystemFrame frame) {
    switch (frame) {
      case ReadySystemFrame():
        _handleWorkerReady();
      case StoppedSystemFrame():
        unawaited(_terminateGracefully());
      case CrashedSystemFrame(:final error, :final stackTrace):
        _terminateWithCrash(error, stackTrace);
      case StopSystemFrame():
        break;
    }
  }

  void _onDataFrame(Object? payload) {
    if (_phase == WorkerPhase.running) {
      _observer.onData(payload);
    }
  }

  void _handleWorkerReady() {
    if (_phase != WorkerPhase.starting) {
      return;
    }

    _phase = WorkerPhase.running;
    _flushPendingOutbound();
    _observer.onStarted();
  }

  void _flushPendingOutbound() {
    final channel = _channel;
    if (channel == null) {
      return;
    }

    while (_pendingOutbound.isNotEmpty) {
      channel.sendData(_pendingOutbound.removeFirst());
    }
  }

  Future<void> _terminateGracefully() async {
    if (_phase == WorkerPhase.terminated) {
      return;
    }

    _phase = WorkerPhase.terminated;
    _pendingOutbound.clear();
    _observer.onStopped();
    await _disposeResources();
  }

  void _terminateWithCrash(Object error, StackTrace stackTrace) {
    if (_phase == WorkerPhase.terminated) {
      return;
    }

    _phase = WorkerPhase.terminated;
    _pendingOutbound.clear();
    _observer.onCrashed(error, stackTrace);
    unawaited(_disposeResources());
  }

  Future<void> _disposeResources() async {
    final channel = _channel;
    _channel = null;
    await Future.wait([
      if (channel != null) channel.close(),
      _forceKillEnvironment(),
    ]);
  }
}
