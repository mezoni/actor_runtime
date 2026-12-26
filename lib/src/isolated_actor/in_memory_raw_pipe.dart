import '../../actors.dart';
import 'channel_frame.dart';
import 'duplex_channel.dart';

final class InMemoryRawPipe implements RawPipe {
  final Scheduler _scheduler;
  InMemoryRawPipe? _peer;
  void Function(ChannelFrame frame)? _reader;
  bool _closed = false;

  InMemoryRawPipe(this._scheduler);

  static (InMemoryRawPipe hostPipe, InMemoryRawPipe workerPipe) pair(
    Scheduler scheduler,
  ) {
    final host = InMemoryRawPipe(scheduler);
    final worker = InMemoryRawPipe(scheduler);
    host._peer = worker;
    worker._peer = host;
    return (host, worker);
  }

  @override
  void bindReader(void Function(ChannelFrame frame) onFrame) {
    _reader = onFrame;
  }

  @override
  void write(ChannelFrame frame) {
    if (_closed) {
      return;
    }
    _peer?._deliver(frame);
  }

  @override
  Future<void> close() async {
    if (_closed) {
      return;
    }
    _closed = true;
    _reader = null;
    _peer = null;
  }

  void _deliver(ChannelFrame frame) {
    if (_closed) {
      return;
    }
    _scheduler.schedule(Duration.zero, () => _deliverAsync(frame));
  }

  void _deliverAsync(ChannelFrame frame) {
    if (_closed) {
      return;
    }
    _reader?.call(frame);
  }
}
