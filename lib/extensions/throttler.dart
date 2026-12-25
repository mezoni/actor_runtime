import 'dart:async';
import 'dart:collection';

import '../actors.dart';

/// Creates a fixed-window rate-limiting proxy [Behavior] that forwards
/// messages of type [Msg] to [target] at most [maxMessages] per [perDuration].
///
/// - Burst messages up to [maxMessages] are forwarded immediately.
/// - Excess messages are buffered (up to [bufferCapacity]) and drained
///   sequentially as refill ticks fire.
/// - Automatically stops and cancels pending timers when [target] terminates.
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

/// Policy applied when incoming messages arrive while the throttler's
/// internal buffer is completely full.
enum ThrottleOverflowPolicy {
  /// Silently drops the newly arriving message and logs a warning.
  dropNew,

  /// Evicts the oldest buffered message to make room for the newest one.
  dropOldest,

  /// Throws a [StateError] (crashing the throttler for supervision).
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
        ctx.system.log(
          '[Throttler] ${ctx.self} dropped ${msg.runtimeType} (buffer full: $bufferCapacity).',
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

extension ActorThrottlerContextExtension<ParentMsg> on ActorContext<ParentMsg> {
  /// Spawns a child throttler proxy owned by this actor (`self`).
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

/// Ergonomic extensions for wrapping any [ActorRef<Msg>] in a rate-limiting throttler.
extension ActorThrottlerSystemExtension on ActorSystem {
  /// Spawns a root throttler proxy limiting delivery to [target] to at most
  /// [maxMessages] per [perDuration].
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
