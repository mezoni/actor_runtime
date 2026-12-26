import 'channel_frame.dart';

typedef SystemFrameHandler = void Function(SystemFrame frame);
typedef DataFrameHandler = void Function(Object? payload);

abstract interface class RawPipe {
  void write(ChannelFrame frame);
  void bindReader(void Function(ChannelFrame frame) onFrame);
  Future<void> close();
}

final class DuplexChannel {
  final RawPipe _pipe;

  SystemFrameHandler? _systemHandler;
  DataFrameHandler? _dataHandler;
  bool _bound = false;
  bool _closed = false;

  DuplexChannel(this._pipe);

  bool get isClosed => _closed;

  void bind({
    required SystemFrameHandler onSystemFrame,
    required DataFrameHandler onData,
  }) {
    if (_closed || _bound) {
      return;
    }
    _bound = true;
    _systemHandler = onSystemFrame;
    _dataHandler = onData;
    _pipe.bindReader(_onRawFrame);
  }

  void sendSystem(SystemFrame frame) {
    if (_closed) {
      return;
    }
    _pipe.write(frame);
  }

  void sendData(Object? payload) {
    if (_closed) {
      return;
    }
    _pipe.write(DataFrame(payload));
  }

  Future<void> close() async {
    if (_closed) {
      return;
    }
    _closed = true;
    _systemHandler = null;
    _dataHandler = null;
    await _pipe.close();
  }

  void _onRawFrame(ChannelFrame frame) {
    if (_closed) {
      return;
    }

    switch (frame) {
      case final SystemFrame sys:
        _dispatchSystem(sys);
      case DataFrame(:final payload):
        _dispatchData(payload);
    }
  }

  void _dispatchSystem(SystemFrame frame) {
    _systemHandler?.call(frame);
  }

  void _dispatchData(Object? payload) {
    _dataHandler?.call(payload);
  }
}
