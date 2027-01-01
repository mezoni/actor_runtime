import 'dart:async';
import 'dart:math';

import '../actors.dart';

/// Deterministic testing harness combining an [ActorSystem] with
/// [VirtualTimeScheduler], causal event recording, and helpers for spawning
/// [TestProbe] instances.
class ActorTestKit {
  /// Virtual clock driving all message deliveries and timers inside [system].
  final VirtualTimeScheduler scheduler;

  /// Chronological list of diagnostic messages emitted by [system].
  final List<String> logs = [];

  /// Chronological list of all delivered [ActorEvent] records captured during
  /// the test.
  final List<ActorEvent> events = [];

  /// Isolated [ActorSystem] under test wired to [scheduler], [logs], and
  /// [events].
  late final ActorSystem system;

  /// Creates an [ActorTestKit] with a [VirtualTimeScheduler] capped at
  /// [maxTasksPerAdvance] tasks per clock advance to guard against infinite
  /// message loops.
  ActorTestKit({int maxTasksPerAdvance = 100000})
      : scheduler =
            VirtualTimeScheduler(maxTasksPerAdvance: maxTasksPerAdvance) {
    system = ActorSystem(
      scheduler: scheduler,
      onEvent: events.add,
    );

    system.logger.listen((record) {
      logs.add(record.toString());
    });
  }

  /// Advances virtual time by [duration], synchronously executing all scheduled
  /// messages and timers due up to `scheduler.now + duration`.
  void advanceTime(Duration duration) {
    scheduler.advanceTime(duration);
  }

  /// Spawns a new [TestProbe] named [name] inside [system] for capturing
  /// messages and observing actor termination.
  TestProbe<Msg> createProbe<Msg>([String name = 'Probe']) {
    return TestProbe<Msg>(system, name);
  }

  /// Clears all pending scheduled tasks, stops all active actors in [system],
  /// and throws a [StateError] if any actors remain leaked.
  void disposeAndVerify() {
    scheduler.clear();
    system.disposeAndVerify();
  }

  /// Looks up a recorded [ActorEvent] by its monotonic [id], or returns `null`
  /// if no matching event exists.
  ActorEvent? eventById(int id) {
    for (var i = 0; i < events.length; i++) {
      final event = events[i];
      if (event.id == id) {
        return event;
      }
    }

    return null;
  }

  /// Executes all immediately pending messages and zero-delay timers without
  /// advancing the virtual clock.
  void flush() {
    scheduler.flush();
  }

  /// Reconstructs the full causal chain of activator events leading up to
  /// [eventId], ordered from the root external trigger down to the target
  /// event.
  List<ActorEvent> traceCausesOf(int eventId) {
    final chain = <ActorEvent>[];
    int? currentId = eventId;
    while (currentId != null) {
      final event = eventById(currentId);
      if (event == null) {
        break;
      }

      chain.add(event);
      currentId = event.activatorId;
    }

    return chain.reversed.toList();
  }
}

/// Test [Scheduler] that injects random delivery delays between `0` and
/// [maxJitterMs] milliseconds to uncover timing-dependent race conditions.
class JitterScheduler implements Scheduler {
  final Random _random;

  final Stopwatch _stopwatch = Stopwatch()..start();

  /// Upper bound in milliseconds for random latency added to each scheduled
  /// delivery.
  final int maxJitterMs;

  /// Creates a [JitterScheduler] with optional [maxJitterMs] and deterministic
  /// PRNG [seed].
  JitterScheduler({this.maxJitterMs = 30, int? seed}) : _random = Random(seed);

  @override
  Duration get now {
    return _stopwatch.elapsed;
  }

  @override
  Timer schedule(Duration delay, void Function() callback) {
    final jitter = Duration(milliseconds: _random.nextInt(maxJitterMs + 1));
    return Timer(delay + jitter, callback);
  }
}

/// Spy actor used in tests to capture incoming messages of type [Msg] and
/// assert on monitored actor lifecycles.
class TestProbe<Msg> {
  final ActorSystem _system;

  final List<Msg> _mailbox = [];

  final Map<AnyActorRef, TerminationReason> _terminatedActors = {};

  /// Strongly-typed [ActorRef] passed to actors under test as a recipient or
  /// `replyTo` target.
  late final ActorRef<Msg> ref;

  late final ActorRef<ActorTerminated<Object?>> _deathWatcher;

  /// Spawns a [TestProbe] named [name] along with its internal DeathWatch
  /// observer inside [_system].
  TestProbe(this._system, String name) {
    ref = _system.spawn<Msg>(name, (ctx) {
      return Behavior((msg) {
        _mailbox.add(msg);
        return Behavior.same();
      });
    });

    _deathWatcher = _system.spawn<ActorTerminated<Object?>>(
      '${name}_DeathWatcher',
      (ctx) {
        return Behavior((signal) {
          _terminatedActors[signal.ref] = signal.reason;
          return Behavior.same();
        });
      },
    );
  }

  /// Whether at least one unconsumed message is currently buffered in this
  /// probe's mailbox.
  bool get hasMessages {
    return _mailbox.isNotEmpty;
  }

  /// Dequeues and returns the next buffered message, asserting that the
  /// mailbox is non-empty and the message is an instance of [T].
  ///
  /// Throws a [StateError] if no message is available or its type does not
  /// match [T].
  T expectMessage<T extends Msg>() {
    if (_mailbox.isEmpty) {
      throw StateError(
          'TestProbe(${ref.name}): Expected $T, but mailbox is empty.');
    }

    final msg = _mailbox.removeAt(0);
    if (msg is! T) {
      throw StateError(
        'TestProbe(${ref.name}): Expected $T, but received ${msg.runtimeType} ($msg).',
      );
    }

    return msg;
  }

  /// Asserts that this probe's mailbox contains no unconsumed messages,
  /// throwing a [StateError] otherwise.
  void expectNoMessage() {
    if (_mailbox.isNotEmpty) {
      throw StateError(
        'TestProbe(${ref.name}): Expected no messages, but found $_mailbox.',
      );
    }
  }

  /// Asserts that [target] is still alive (has not terminated yet).
  void expectNotTerminated(AnyActorRef target) {
    if (_terminatedActors.containsKey(target)) {
      throw StateError(
        'TestProbe(${ref.name}): Expected $target to still be alive, but it terminated (${_terminatedActors[target]}).',
      );
    }
  }

  /// Asserts that [target] has terminated (requires a prior [watch] call),
  /// returning its [TerminationReason].
  TerminationReason expectTerminated(AnyActorRef target) {
    final reason = _terminatedActors[target];
    if (reason == null) {
      throw StateError(
        'TestProbe(${ref.name}): Expected $target to be terminated, but it is still alive.',
      );
    }

    return reason;
  }

  /// Subscribes this probe to [target]'s termination via [ActorSystem.watch]
  /// so subsequent [expectTerminated] and [expectNotTerminated] assertions can
  /// inspect its status.
  void watch<T>(ActorRef<T> target) {
    _system.watch<ActorTerminated<Object?>, T>(
      watcher: _deathWatcher,
      target: target,
      onTerminated: (signal) {
        return ActorTerminated<Object?>(signal.ref, signal.reason);
      },
    );
  }
}

/// Deterministic, manual-clock [Scheduler] that replaces wall-clock [Timer]s
/// in tests.
///
/// Preserves strict chronological ordering and FIFO tie-breaking for tasks
/// scheduled at the exact same virtual timestamp.
class VirtualTimeScheduler implements Scheduler {
  /// Safety limit on the number of tasks executed during a single
  /// [advanceTime] call before throwing a [StateError] to prevent infinite
  /// message loops from hanging tests.
  final int maxTasksPerAdvance;

  Duration _now = Duration.zero;

  int _sequence = 0;

  final List<_VirtualTask> _queue = [];

  /// Creates a [VirtualTimeScheduler] starting at [Duration.zero] with a loop
  /// guard of [maxTasksPerAdvance].
  VirtualTimeScheduler({this.maxTasksPerAdvance = 100000});

  /// Current elapsed virtual time since the scheduler was created.
  @override
  Duration get now {
    return _now;
  }

  /// Advances virtual time by [duration], executing all active tasks due at or
  /// before `now + duration` in chronological and FIFO order.
  ///
  /// Throws an [ArgumentError] if [duration] is negative, or a [StateError] if
  /// [maxTasksPerAdvance] is exceeded.
  void advanceTime(Duration duration) {
    if (duration.isNegative) {
      throw ArgumentError.value(
          duration, 'duration', 'Cannot go back in time.');
    }

    final targetTime = _now + duration;
    var executed = 0;
    while (_queue.isNotEmpty && _queue.first.executeAt <= targetTime) {
      final task = _queue.removeAt(0);
      _now = task.executeAt;
      if (task.isActive) {
        if (++executed > maxTasksPerAdvance) {
          throw StateError(
            'VirtualTimeScheduler exceeded $maxTasksPerAdvance tasks during '
            'advanceTime($duration) at $_now. Possible infinite message loop.',
          );
        }

        task._cancelled = true;
        task.callback();
      }
    }

    _now = targetTime;
  }

  /// Discards all pending scheduled tasks without executing them.
  void clear() {
    _queue.clear();
  }

  /// Synchronously drains all tasks scheduled for the current virtual timestamp
  /// (`advanceTime(Duration.zero)`).
  void flush() {
    advanceTime(Duration.zero);
  }

  @override
  Timer schedule(Duration delay, void Function() callback) {
    final executeAt = _now + (delay.isNegative ? Duration.zero : delay);
    final task = _VirtualTask(executeAt, _sequence++, callback);
    _queue.add(task);
    _queue.sort((a, b) {
      final timeCmp = a.executeAt.compareTo(b.executeAt);
      return timeCmp != 0 ? timeCmp : a.id.compareTo(b.id);
    });

    return task;
  }
}

class _VirtualTask implements Timer {
  final Duration executeAt;

  final int id;

  final void Function() callback;

  bool _cancelled = false;

  _VirtualTask(this.executeAt, this.id, this.callback);

  @override
  bool get isActive {
    return !_cancelled;
  }

  @override
  int get tick {
    return 0;
  }

  @override
  void cancel() {
    _cancelled = true;
  }
}

/// Test teardown helpers for [ActorSystem].
extension ActorSystemTestExtension on ActorSystem {
  /// Forcefully terminates all active actors and throws a [StateError] if any
  /// leaked actors remain active.
  void disposeAndVerify() {
    terminateAll();
    if (activeActorCount != 0) {
      throw StateError(
        'ActorSystem.disposeAndVerify(): Expected 0 active actors after '
        'terminateAll(), but found $activeActorCount.',
      );
    }
  }
}
