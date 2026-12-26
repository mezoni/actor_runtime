import 'dart:async';
import 'dart:isolate';

import 'duplex_channel.dart';
import 'isolate_packets.dart';
import 'isolate_raw_pipe.dart';
import 'isolate_worker_adapter.dart';
import 'worker_adapters.dart';

/// Host-side adapter spawning and monitoring a physical Dart VM [Isolate].
final class IsolateHostAdapter implements HostAdapter {
  final String? debugName;

  void _onHandshakeMessage(Object? message) {
    if (_handshakeCompleted || _killed) {
      return;
    }
    if (message is! (SendPort, SendPort)) {
      return;
    }

    final (workerHandshakePort, workerDataPort) = message;
    _handshakeCompleted = true;

    unawaited(_handshakeSub?.cancel());
    _handshakeSub = null;
    _handshakePort?.close();
    _handshakePort = null;

    final hostDataPort = ReceivePort();
    final pipe = IsolateRawPipe(outPort: workerDataPort, inPort: hostDataPort);
    final channel = DuplexChannel(pipe);

    workerHandshakePort.send(hostDataPort.sendPort);
    _onChannelReady?.call(channel);
  }

  Isolate? _isolate;
  ReceivePort? _handshakePort;
  ReceivePort? _exitPort;
  ReceivePort? _errorPort;
  StreamSubscription<Object?>? _handshakeSub;
  StreamSubscription<Object?>? _exitSub;
  StreamSubscription<Object?>? _errorSub;

  void Function(DuplexChannel channel)? _onChannelReady;
  void Function(Object error, StackTrace stackTrace)? _onEnvironmentFailed;
  bool _handshakeCompleted = false;
  bool _killed = false;

  IsolateHostAdapter({this.debugName});

  @override
  Future<void> launch<Init>({
    required IsolatedEntryPoint<Init> entryPoint,
    required Init init,
    required void Function(DuplexChannel channel) onChannelReady,
    required void Function(Object error, StackTrace stackTrace)
        onEnvironmentFailed,
  }) async {
    _onChannelReady = onChannelReady;
    _onEnvironmentFailed = onEnvironmentFailed;

    final handshakePort = ReceivePort();
    final exitPort = ReceivePort();
    final errorPort = ReceivePort();

    _handshakePort = handshakePort;
    _exitPort = exitPort;
    _errorPort = errorPort;

    _handshakeSub = handshakePort.listen(_onHandshakeMessage);
    _exitSub = exitPort.listen(_onIsolateExit);
    _errorSub = errorPort.listen(_onIsolateUncaughtError);

    final bootstrapPacket = IsolateBootstrapPacket<Init>(
      hostHandshakePort: handshakePort.sendPort,
      entryPoint: entryPoint,
      init: init,
    );

    final isolate = await Isolate.spawn<IsolateBootstrapPacket<Init>>(
      _isolateEntryPoint<Init>,
      bootstrapPacket,
      paused: true,
      errorsAreFatal: true,
      debugName: debugName,
    );

    if (_killed) {
      isolate.kill(priority: Isolate.immediate);
      await _cleanupMonitoringPorts();
      return;
    }

    _isolate = isolate;
    isolate.addOnExitListener(exitPort.sendPort);
    isolate.addErrorListener(errorPort.sendPort);
    isolate.resume(isolate.pauseCapability!);
  }

  @override
  Future<void> kill() async {
    if (_killed) {
      return;
    }
    _killed = true;

    final isolate = _isolate;
    _isolate = null;
    if (isolate != null) {
      isolate.kill(priority: Isolate.immediate);
    }

    await _cleanupMonitoringPorts();
  }

  void _onIsolateUncaughtError(Object? rawError) {
    if (_killed) {
      return;
    }

    final (error, stackTrace) = _parseIsolateError(rawError);
    _onEnvironmentFailed?.call(error, stackTrace);
  }

  void _onIsolateExit(Object? _) {
    if (_killed) {
      return;
    }

    unawaited(_cleanupMonitoringPorts());
    _onEnvironmentFailed?.call(
      RemoteError('Isolate exited unexpectedly without completing', ''),
      StackTrace.empty,
    );
  }

  (Object, StackTrace) _parseIsolateError(Object? rawError) {
    if (rawError is List && rawError.length >= 2) {
      final errText = rawError[0]?.toString() ?? 'Unknown isolate error';
      final stText = rawError[1]?.toString() ?? '';
      return (RemoteError(errText, stText), StackTrace.fromString(stText));
    }
    return (
      RemoteError(rawError?.toString() ?? 'Unknown isolate error', ''),
      StackTrace.empty,
    );
  }

  Future<void> _cleanupMonitoringPorts() async {
    await _handshakeSub?.cancel();
    _handshakeSub = null;
    _handshakePort?.close();
    _handshakePort = null;

    await _exitSub?.cancel();
    _exitSub = null;
    _exitPort?.close();
    _exitPort = null;

    await _errorSub?.cancel();
    _errorSub = null;
    _errorPort?.close();
    _errorPort = null;
  }
}

void _isolateEntryPoint<Init>(IsolateBootstrapPacket<Init> packet) {
  const adapter = IsolateWorkerAdapter();
  unawaited(
    adapter.bootstrap<Init>(
      rawBootstrapHandle: packet.hostHandshakePort,
      entryPoint: packet.entryPoint,
      init: packet.init,
    ),
  );
}

final class SendableCrashPayload {
  final Object error;
  final StackTrace stackTrace;

  const SendableCrashPayload(this.error, this.stackTrace);
}
