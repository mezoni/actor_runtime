import 'dart:async';
import 'dart:collection';

import '_time.dart';

/// Production [Scheduler] backed by standard Dart [Timer]s on the current
/// isolate's event loop.
final class DefaultScheduler implements Scheduler {
  /// Maximum number of zero-delay tasks processed per event loop turn.
  /// Prevents I/O and delayed timers (e.g., timeouts) from starving during
  /// tight actor ping-pong loops.
  static const int _maxBatchPerTurn = 128;

  final Stopwatch _stopwatch = Stopwatch()..start();
  final Queue<_QueuedZeroTimer> _zeroQueue = Queue<_QueuedZeroTimer>();
  Timer? _drainTimer;

  @override
  Duration get now {
    return _stopwatch.elapsed;
  }

  @override
  Timer schedule(Duration delay, void Function() callback) {
    if (delay <= Duration.zero) {
      final task = _QueuedZeroTimer(callback);
      _zeroQueue.addLast(task);
      _drainTimer ??= Timer(Duration.zero, _drain);
      return task;
    }

    return Timer(delay, callback);
  }

  void _drain() {
    _drainTimer = null;
    var processed = 0;

    try {
      while (_zeroQueue.isNotEmpty && processed < _maxBatchPerTurn) {
        final task = _zeroQueue.removeFirst();
        if (task._isCancelled) {
          continue;
        }

        task._isActive = false;
        processed++;
        task._callback();
      }
    } finally {
      if (_zeroQueue.isNotEmpty) {
        _drainTimer ??= Timer(Duration.zero, _drain);
      }
    }
  }
}

final class _QueuedZeroTimer implements Timer {
  final void Function() _callback;
  bool _isActive = true;
  bool _isCancelled = false;

  _QueuedZeroTimer(this._callback);

  @override
  bool get isActive => _isActive;

  @override
  int get tick => _isActive ? 0 : 1;

  @override
  void cancel() {
    _isCancelled = true;
    _isActive = false;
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
