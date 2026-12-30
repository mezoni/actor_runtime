import '_time.dart';

/// Production [Scheduler] backed by standard Dart [Timer]s on the current
/// isolate's event loop.
final class DefaultScheduler implements Scheduler {
  final Stopwatch _stopwatch = Stopwatch()..start();

  @override
  Duration get now {
    return _stopwatch.elapsed;
  }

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
  /// Monotonic elapsed duration since this scheduler was initialized.
  ///
  /// Backed by a [Stopwatch] in production schedulers and deterministic
  /// virtual time in test schedulers, serving as the single source of truth
  /// for time-based calculations and cooldowns.
  Duration get now;

  /// Schedules [callback] to execute once after [delay], returning a [Timer]
  /// handle that can cancel the pending execution.
  Timer schedule(Duration delay, void Function() callback);
}
