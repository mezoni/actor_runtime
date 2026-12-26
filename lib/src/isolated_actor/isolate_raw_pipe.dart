import 'dart:async';
import 'dart:isolate';

import 'channel_frame.dart';
import 'duplex_channel.dart';
import 'isolate_host_adapter.dart';

/// Raw transport pipe over a Dart VM [SendPort] / [ReceivePort] pair.
final class IsolateRawPipe implements RawPipe {
  final SendPort _outPort;
  final ReceivePort _inPort;

  StreamSubscription<Object?>? _subscription;
  void Function(ChannelFrame frame)? _reader;
  bool _closed = false;

  IsolateRawPipe({
    required SendPort outPort,
    required ReceivePort inPort,
  })  : _outPort = outPort,
        _inPort = inPort;

  @override
  void bindReader(void Function(ChannelFrame frame) onFrame) {
    _reader = onFrame;
    _subscription ??= _inPort.listen(_onRawMessage);
  }

  @override
  Future<void> close() async {
    if (_closed) {
      return;
    }
    _closed = true;
    _reader = null;
    await _subscription?.cancel();
    _subscription = null;
    _inPort.close();
  }

  @override
  void write(ChannelFrame frame) {
    if (_closed) {
      return;
    }

    if (frame is CrashedSystemFrame) {
      _writeCrashFrame(frame);
      return;
    }

    _outPort.send(frame);
  }

  ChannelFrame? _decodeFrame(Object? raw) {
    if (raw is ChannelFrame) {
      return raw;
    }
    if (raw is SendableCrashPayload) {
      return CrashedSystemFrame(raw.error, raw.stackTrace);
    }
    return null;
  }

  void _onRawMessage(Object? raw) {
    if (_closed) {
      return;
    }

    final frame = _decodeFrame(raw);
    if (frame != null) {
      _reader?.call(frame);
    }
  }

  void _writeCrashFrame(CrashedSystemFrame frame) {
    try {
      _outPort.send(SendableCrashPayload(frame.error, frame.stackTrace));
    } catch (_) {
      _outPort.send(
        SendableCrashPayload(
          RemoteError(frame.error.toString(), frame.stackTrace.toString()),
          StackTrace.empty,
        ),
      );
    }
  }
}
