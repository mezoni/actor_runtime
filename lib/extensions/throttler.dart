import 'dart:async';
import 'dart:collection';

import '../actors.dart';

/// Creates a fixed-window rate-limiting proxy [Behavior] that forwards
/// messages of type [Msg] to [target] at a maximum rate of [maxMessages] per
/// [perDuration].
///
/// The behavior manages throughput and lifecycle automatically inside [ctx]:
/// - **Immediate burst:** Up to [maxMessages] arriving within the current
///   window are forwarded immediately to [target].
/// - **Bounded buffering:** Excess messages are queued in an internal FIFO
///   buffer up to [bufferCapacity] and drained in order as window refill timers
///   fire on the system scheduler.
/// - **Overflow handling:** When the buffer is full, [overflowPolicy]
///   determines whether to discard the incoming message
///   ([ThrottleOverflowPolicy.dropNew]), evict the oldest queued message
///   ([ThrottleOverflowPolicy.dropOldest]), or throw a [StateError]
///   ([ThrottleOverflowPolicy.throwError]).
/// - **Lifecycle binding:** Watches [target] via `DeathWatch`; stops
///   immediately if [target] is already dead or terminates later, canceling any
///   pending refill timer on shutdown.
///
/// Throws an [ArgumentError] if [maxMessages] is less than `1`, [perDuration]
/// is zero or negative, or [bufferCapacity] is less than `1`.
Behavior<Object?> createThrottlerBehavior<Msg>(
  ActorContext<Object?> ctx, {
  required ActorRef<Msg> target,
  required int maxMessages,
  required Duration perDuration,
  int bufferCapacity = 256,
  ThrottleOverflowPolicy overflowPolicy = ThrottleOverflowPolicy.dropNew,
}) {
  if (maxMessages <= 0) {
    throw ArgumentError.value(
      maxMessages,
      'maxMessages',
      'Must be greater than zero.',
    );
  }

  if (perDuration.isNegative || perDuration == Duration.zero) {
    throw ArgumentError.value(
      perDuration,
      'perDuration',
      'Must be a positive duration.',
    );
  }

  if (bufferCapacity <= 0) {
    throw ArgumentError.value(
      bufferCapacity,
      'bufferCapacity',
      'Must be greater than zero.',
    );
  }

  final machine = _ThrottlerMachine<Msg>(
    ctx,
    target: target,
    maxMessages: maxMessages,
    perDuration: perDuration,
    bufferCapacity: bufferCapacity,
    overflowPolicy: overflowPolicy,
  );

  ctx.watch<Msg>(
    target: target,
    onTerminated: (_) {
      return const _TargetStopped();
    },
  );

  return Behavior<Object?>((rawMsg) {
    if (rawMsg is _TargetStopped) {
      machine.dispose();
      return Behavior.stopped();
    }

    if (rawMsg is _RefillTick) {
      machine.onRefillTick();
      return Behavior.same();
    }

    machine.enqueueOrForward(rawMsg as Msg);
    return Behavior.same();
  });
}

/// Strategy applied when an incoming message arrives while a throttler's
/// internal FIFO buffer has reached `bufferCapacity`.
enum ThrottleOverflowPolicy {
  /// Discards the newly arriving message and logs a warning without disturbing
  /// messages already queued in the buffer.
  dropNew,

  /// Evicts the oldest message at the head of the buffer to make room for the
  /// newly arriving message at the tail.
  dropOldest,

  /// Throws a [StateError] on overflow, crashing the throttler so an enclosing
  /// supervisor can decide whether to stop, restart, or escalate.
  throwError,
}

final class _RefillTick {
  const _RefillTick();
}

final class _TargetStopped {
  const _TargetStopped();
}

final class _ThrottlerMachine<Msg> {
  final ActorContext<Object?> ctx;
  final ActorRef<Msg> target;
  final int maxMessages;
  final Duration perDuration;
  final int bufferCapacity;
  final ThrottleOverflowPolicy overflowPolicy;
  final Queue<Msg> _buffer = ListQueue<Msg>();
  late int _availableTokens = maxMessages;
  Timer? _refillTimer;

  _ThrottlerMachine(
    this.ctx, {
    required this.target,
    required this.maxMessages,
    required this.perDuration,
    required this.bufferCapacity,
    required this.overflowPolicy,
  });

  void dispose() {
    _cancelRefillTimer();
    _buffer.clear();
  }

  void enqueueOrForward(Msg msg) {
    if (_availableTokens > 0 && _buffer.isEmpty) {
      _availableTokens--;
      ctx.send(target, msg);
      _ensureRefillTimer();
      return;
    }

    if (_buffer.length >= bufferCapacity) {
      _handleOverflow(msg);
      return;
    }

    _buffer.addLast(msg);
    _ensureRefillTimer();
  }

  void onRefillTick() {
    _refillTimer = null;
    _availableTokens = maxMessages;
    _drainAvailable();

    if (_buffer.isNotEmpty) {
      _ensureRefillTimer();
    }
  }

  void _cancelRefillTimer() {
    _refillTimer?.cancel();
    _refillTimer = null;
  }

  void _drainAvailable() {
    while (_availableTokens > 0 && _buffer.isNotEmpty) {
      _availableTokens--;
      ctx.send(target, _buffer.removeFirst());
    }
  }

  void _ensureRefillTimer() {
    if (_refillTimer != null) {
      return;
    }

    _refillTimer = ctx.scheduleSelf(const _RefillTick(), perDuration);
  }

  void _handleOverflow(Msg msg) {
    switch (overflowPolicy) {
      case ThrottleOverflowPolicy.dropNew:
        ctx.logger.logInfo(
          'Throttler',
          '${ctx.self} dropped ${msg.runtimeType} (buffer full: $bufferCapacity).',
        );

        _ensureRefillTimer();

      case ThrottleOverflowPolicy.dropOldest:
        _buffer.removeFirst();
        _buffer.addLast(msg);
        _ensureRefillTimer();

      case ThrottleOverflowPolicy.throwError:
        throw StateError(
          'Throttler buffer overflow: exceeded capacity of $bufferCapacity messages.',
        );
    }
  }
}

/// Convenience extension on [ActorContext] for spawning supervised child
/// rate-limiting throttler proxies from inside a parent actor's [Behavior].
extension ActorThrottlerContextExtension<ParentMsg> on ActorContext<ParentMsg> {
  /// Spawns a child fixed-window throttler proxy named [name] owned by this
  /// actor (`self`) that forwards messages of type [Msg] to [target] at most
  /// [maxMessages] per [perDuration].
  ///
  /// Excess messages are queued in an internal FIFO buffer up to
  /// [bufferCapacity] and handled according to [overflowPolicy] when full
  /// (defaults to [ThrottleOverflowPolicy.dropNew]). The throttler
  /// automatically terminates and cancels pending refill timers if either this
  /// parent actor or [target] stops.
  ///
  /// Throws an [ArgumentError] if [maxMessages] is less than `1`, [perDuration]
  /// is zero or negative, or [bufferCapacity] is less than `1`.
  ActorRef<Msg> spawnThrottler<Msg>(
    String name, {
    required ActorRef<Msg> target,
    required int maxMessages,
    required Duration perDuration,
    int bufferCapacity = 256,
    ThrottleOverflowPolicy overflowPolicy = ThrottleOverflowPolicy.dropNew,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) {
        return createThrottlerBehavior<Msg>(
          ctx,
          target: target,
          maxMessages: maxMessages,
          perDuration: perDuration,
          bufferCapacity: bufferCapacity,
          overflowPolicy: overflowPolicy,
        );
      },
    );

    return ActorRef<Msg>.castFrom(ref);
  }
}

/// Convenience extension on [ActorSystem] for spawning root fixed-window
/// rate-limiting throttler proxies at the top level of the actor hierarchy.
extension ActorThrottlerSystemExtension on ActorSystem {
  /// Spawns a root fixed-window throttler proxy named [name] on this
  /// [ActorSystem] that forwards messages of type [Msg] to [target] at a
  /// maximum rate of [maxMessages] per [perDuration].
  ///
  /// Burst messages up to [maxMessages] are forwarded immediately, while
  /// excess messages are queued in a bounded FIFO buffer of size
  /// [bufferCapacity] and drained as refill windows tick. When the buffer is
  /// full, [overflowPolicy] governs how new messages are handled (defaults to
  /// [ThrottleOverflowPolicy.dropNew]). Automatically terminates and cancels
  /// pending timers when [target] stops.
  ///
  /// Throws an [ArgumentError] if [maxMessages] is less than `1`, [perDuration]
  /// is zero or negative, or [bufferCapacity] is less than `1`.
  ActorRef<Msg> spawnThrottler<Msg>(
    String name, {
    required ActorRef<Msg> target,
    required int maxMessages,
    required Duration perDuration,
    int bufferCapacity = 256,
    ThrottleOverflowPolicy overflowPolicy = ThrottleOverflowPolicy.dropNew,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) {
        return createThrottlerBehavior<Msg>(
          ctx,
          target: target,
          maxMessages: maxMessages,
          perDuration: perDuration,
          bufferCapacity: bufferCapacity,
          overflowPolicy: overflowPolicy,
        );
      },
    );

    return ActorRef<Msg>.castFrom(ref);
  }
}
