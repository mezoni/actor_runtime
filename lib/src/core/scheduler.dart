import '_time.dart';

/// Production [Scheduler] backed by standard Dart [Timer]s on the current
/// isolate's event loop.
final class DefaultScheduler implements Scheduler {
  /// Creates a default event-loop scheduler.
  const DefaultScheduler();

  @override
  Timer schedule(Duration delay, void Function() callback) {
    return Timer(delay, callback);
  }
}

/// Abstraction over delayed task execution used by [ActorSystem].
///
/// Decouples message delivery and idle watchdogs from wall-clock [Timer]s,
/// allowing deterministic virtual time (`VirtualTimeScheduler`) or controlled
/// latency injection (`JitterScheduler`) in tests.
abstract interface class Scheduler {
  /// Schedules [callback] to execute once after [delay], returning a [Timer]
  /// handle that can cancel the pending execution.
  Timer schedule(Duration delay, void Function() callback);
}
