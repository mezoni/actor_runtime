sealed class ChannelFrame {
  const ChannelFrame();
}

sealed class SystemFrame extends ChannelFrame {
  const SystemFrame();
}

final class ReadySystemFrame extends SystemFrame {
  const ReadySystemFrame();
}

final class StopSystemFrame extends SystemFrame {
  const StopSystemFrame();
}

final class StoppedSystemFrame extends SystemFrame {
  const StoppedSystemFrame();
}

final class CrashedSystemFrame extends SystemFrame {
  final Object error;
  final StackTrace stackTrace;

  const CrashedSystemFrame(this.error, this.stackTrace);
}

final class DataFrame extends ChannelFrame {
  final Object? payload;

  const DataFrame(this.payload);
}
