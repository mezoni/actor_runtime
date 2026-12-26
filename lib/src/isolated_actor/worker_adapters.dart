import 'dart:async';

import 'channel_frame.dart';
import 'duplex_channel.dart';

final class WorkerEnvironment {
  final DuplexChannel _channel;

  void Function()? _onStopCallback;
  DataFrameHandler? _onDataCallback;
  bool _startedNotified = false;
  bool _finished = false;

  WorkerEnvironment(this._channel) {
    _channel.bind(
      onSystemFrame: _onSystemFrame,
      onData: _onDataFrame,
    );
  }

  void onData(DataFrameHandler callback) {
    _onDataCallback = callback;
  }

  void sendData(Object? payload) {
    _channel.sendData(payload);
  }

  void onStop(void Function() callback) {
    _onStopCallback = callback;
  }

  void notifyStarted() {
    if (_startedNotified || _finished) {
      return;
    }
    _startedNotified = true;
    _channel.sendSystem(const ReadySystemFrame());
  }

  Future<void> finishGracefully() async {
    if (_finished) {
      return;
    }
    _finished = true;
    _channel.sendSystem(const StoppedSystemFrame());
    await _channel.close();
  }

  Future<void> failWithCrash(Object error, StackTrace stackTrace) async {
    if (_finished) {
      return;
    }
    _finished = true;
    _channel.sendSystem(CrashedSystemFrame(error, stackTrace));
    await _channel.close();
  }

  void _onSystemFrame(SystemFrame frame) {
    if (frame is StopSystemFrame) {
      _handleHostStop();
    }
  }

  void _onDataFrame(Object? payload) {
    _onDataCallback?.call(payload);
  }

  void _handleHostStop() {
    _onStopCallback?.call();
    unawaited(finishGracefully());
  }
}

typedef IsolatedEntryPoint<Init> = FutureOr<void> Function(
  WorkerEnvironment env,
  Init init,
);

abstract interface class HostAdapter {
  Future<void> launch<Init>({
    required IsolatedEntryPoint<Init> entryPoint,
    required Init init,
    required void Function(DuplexChannel channel) onChannelReady,
    required void Function(Object error, StackTrace stackTrace)
        onEnvironmentFailed,
  });

  Future<void> kill();
}

abstract interface class WorkerAdapter {
  Future<void> bootstrap<Init>({
    required Object? rawBootstrapHandle,
    required IsolatedEntryPoint<Init> entryPoint,
    required Init init,
  });
}
