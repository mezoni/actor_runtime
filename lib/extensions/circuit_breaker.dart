import 'dart:async';

import '../actors.dart';

/// Creates a [Behavior<CircuitBreakerMsg>] implementing the 3-state
/// Circuit Breaker pattern (`Closed` -> `Open` -> `HalfOpen`).
Behavior<CircuitBreakerMsg> createCircuitBreakerBehavior(
  ActorContext<CircuitBreakerMsg> ctx, {
  required int maxFailures,
  required Duration resetTimeout,
  void Function(CircuitState from, CircuitState to)? onStateChange,
}) {
  if (maxFailures <= 0) {
    throw ArgumentError.value(
      maxFailures,
      'maxFailures',
      'Must be greater than zero.',
    );
  }

  if (resetTimeout.isNegative) {
    throw ArgumentError.value(
      resetTimeout,
      'resetTimeout',
      'Must not be negative.',
    );
  }

  final machine = _CircuitBreakerMachine(
    ctx,
    maxFailures: maxFailures,
    resetTimeout: resetTimeout,
    onStateChange: onStateChange,
  );

  return Behavior<CircuitBreakerMsg>((msg) {
    switch (msg) {
      case GetCircuitState(:final replyTo):
        ctx.send(replyTo, machine.state);
        return Behavior.same();

      case ResetCircuitBreaker():
        machine.transitionTo(CircuitState.closed);
        return Behavior.same();

      case _AttemptHalfOpen():
        machine.attemptHalfOpen();
        return Behavior.same();

      case ExecuteProtected():
        msg.captureType(machine.handleExecute);
        return Behavior.same();

      case _CallSucceeded():
        msg.captureType(machine.handleSuccess);
        return Behavior.same();

      case _CallFailed():
        msg.captureType(machine.handleFailure);
        return Behavior.same();
    }
  });
}

/// Ergonomic client wrapper around an [ActorRef<CircuitBreakerMsg>] for
/// external callers (UI, repositories, HTTP handlers).
///
/// Inside actor [Behavior]s, send [ExecuteProtected], [GetCircuitState], or
/// [ResetCircuitBreaker] directly to [ref] via `ctx.ask` / `ctx.send`.
final class CircuitBreaker {
  final ActorSystem system;

  final ActorRef<CircuitBreakerMsg> ref;

  /// Spawns a root [CircuitBreaker] inside [system].
  factory CircuitBreaker.spawn(
    ActorSystem system, {
    String name = 'CircuitBreaker',
    int maxFailures = 3,
    Duration resetTimeout = const Duration(seconds: 5),
    void Function(CircuitState from, CircuitState to)? onStateChange,
  }) {
    final ref = system.spawn<CircuitBreakerMsg>(
      name,
      (ctx) {
        return createCircuitBreakerBehavior(
          ctx,
          maxFailures: maxFailures,
          resetTimeout: resetTimeout,
          onStateChange: onStateChange,
        );
      },
    );

    return CircuitBreaker._(system, ref);
  }

  CircuitBreaker._(this.system, this.ref);

  /// Queries the current [CircuitState] for external health checks or UI.
  Future<CircuitState> currentState() {
    return system.askAsync<CircuitBreakerMsg, CircuitState>(
      ref,
      GetCircuitState.new,
    );
  }

  /// Executes [task] through the circuit breaker in pure CPS style without
  /// allocating an extra [Completer], invoking [onSuccess] or [onError].
  void execute<R>(
    Future<R> Function() task, {
    required void Function(R value) onSuccess,
    required void Function(Object error, StackTrace stackTrace) onError,
    Duration? timeout = const Duration(seconds: 30),
  }) {
    system.request<CircuitBreakerMsg, CircuitOutcome<R>>(
      ref,
      (replyTo) {
        return ExecuteProtected<R>(task, replyTo, timeout: timeout);
      },
      timeout:
          timeout == null ? null : timeout + const Duration(milliseconds: 50),
      onDone: (outcome) {
        switch (outcome) {
          case CircuitSuccess(:final value):
            onSuccess(value);
          case CircuitFailure(:final error, :final stackTrace):
            onError(error, stackTrace);
        }
      },
      onError: onError,
    );
  }

  /// Executes [task] through the circuit breaker and returns a [Future].
  ///
  /// Throws [CircuitBreakerOpenException] immediately when the breaker is OPEN,
  /// or rethrows the underlying task error if it fails.
  Future<R> executeAsync<R>(
    Future<R> Function() task, {
    Duration? timeout = const Duration(seconds: 30),
  }) async {
    final outcome = await system.askAsync<CircuitBreakerMsg, CircuitOutcome<R>>(
      ref,
      (replyTo) {
        return ExecuteProtected<R>(task, replyTo, timeout: timeout);
      },
      timeout:
          timeout == null ? null : timeout + const Duration(milliseconds: 50),
    );

    return switch (outcome) {
      CircuitSuccess(:final value) => value,
      CircuitFailure(:final error, :final stackTrace) =>
        Error.throwWithStackTrace(error, stackTrace),
    };
  }

  /// Manually resets the circuit breaker to [CircuitState.closed].
  void reset() {
    system.send(ref, const ResetCircuitBreaker());
  }
}

/// Protocol messages accepted by the circuit breaker actor.
sealed class CircuitBreakerMsg implements RequestMessage<CircuitBreakerMsg> {
  const CircuitBreakerMsg();
}

/// Thrown immediately when calling a circuit breaker in the [CircuitState.open] state.
final class CircuitBreakerOpenException implements Exception {
  final String breakerName;

  final Duration remainingCooldown;

  const CircuitBreakerOpenException(
    this.breakerName, {
    this.remainingCooldown = Duration.zero,
  });

  @override
  String toString() {
    return 'CircuitBreakerOpenException($breakerName is OPEN; retry after $remainingCooldown)';
  }
}

final class CircuitFailure extends CircuitOutcome<Never> {
  final Object error;

  final StackTrace stackTrace;

  const CircuitFailure(this.error, this.stackTrace);
}

/// Result wrapper returned from a protected execution.
sealed class CircuitOutcome<R> {
  const CircuitOutcome();
}

/// Current state of a [CircuitBreaker].
enum CircuitState {
  /// Normal operation: requests pass through and failures are counted.
  closed,

  /// Tripped state: requests fail fast with [CircuitBreakerOpenException].
  open,

  /// Trial state: a single probe request is allowed to test service recovery.
  halfOpen,
}

final class CircuitSuccess<R> extends CircuitOutcome<R> {
  final R value;

  const CircuitSuccess(this.value);
}

/// Requests protected execution of [task], replying with [CircuitOutcome<R>].
final class ExecuteProtected<R> extends CircuitBreakerMsg {
  final Future<R> Function() task;

  @override
  final ActorRef<CircuitOutcome<R>> replyTo;

  final Duration? timeout;

  ExecuteProtected(this.task, this.replyTo, {this.timeout});

  T captureType<T>(T Function<E>(ExecuteProtected<E> msg) fn) {
    return fn<R>(this);
  }

  @override
  ExecuteProtected<R> withReplyTo(ActorRef<Object?> replyTo) {
    return ExecuteProtected<R>(task, replyTo.castTo(), timeout: timeout);
  }
}

/// Queries the current [CircuitState] of the breaker.
final class GetCircuitState extends CircuitBreakerMsg {
  @override
  final ActorRef<CircuitState> replyTo;

  GetCircuitState(this.replyTo);

  @override
  GetCircuitState withReplyTo(ActorRef<Object?> replyTo) {
    return GetCircuitState(replyTo.castTo());
  }
}

/// Manually resets the breaker back to [CircuitState.closed].
final class ResetCircuitBreaker extends CircuitBreakerMsg with NoReplyRequest {
  const ResetCircuitBreaker();
}

final class _AttemptHalfOpen extends CircuitBreakerMsg with NoReplyRequest {
  const _AttemptHalfOpen();
}

final class _CallFailed<R> extends CircuitBreakerMsg with NoReplyRequest {
  final Object error;

  final StackTrace stackTrace;

  @override
  final ActorRef<CircuitOutcome<R>> replyTo;

  final bool wasTrial;

  _CallFailed(
    this.error,
    this.stackTrace,
    this.replyTo, {
    required this.wasTrial,
  });

  T captureType<T>(T Function<E>(_CallFailed<E> msg) fn) {
    return fn<R>(this);
  }
}

final class _CallSucceeded<R> extends CircuitBreakerMsg with NoReplyRequest {
  final R value;

  @override
  final ActorRef<CircuitOutcome<R>> replyTo;

  final bool wasTrial;

  _CallSucceeded(this.value, this.replyTo, {required this.wasTrial});

  T captureType<T>(T Function<E>(_CallSucceeded<E> msg) fn) {
    return fn<R>(this);
  }
}

final class _CircuitBreakerMachine {
  final ActorContext<CircuitBreakerMsg> ctx;
  final int maxFailures;
  final Duration resetTimeout;
  final void Function(CircuitState from, CircuitState to)? onStateChange;

  CircuitState state = CircuitState.closed;
  int _consecutiveFailures = 0;
  bool _trialInFlight = false;
  Duration? _openedAt;
  Timer? _halfOpenTimer;

  _CircuitBreakerMachine(
    this.ctx, {
    required this.maxFailures,
    required this.resetTimeout,
    this.onStateChange,
  });

  void attemptHalfOpen() {
    if (state == CircuitState.open) {
      transitionTo(CircuitState.halfOpen);
    }
  }

  void handleExecute<R>(ExecuteProtected<R> msg) {
    switch (state) {
      case CircuitState.open:
        _rejectFast(
          msg.replyTo,
          CircuitBreakerOpenException(
            ctx.self.name,
            remainingCooldown: _remainingCooldown(),
          ),
          StackTrace.current,
        );

      case CircuitState.halfOpen:
        if (_trialInFlight) {
          _rejectFast(
            msg.replyTo,
            CircuitBreakerOpenException(
              ctx.self.name,
              remainingCooldown: resetTimeout,
            ),
            StackTrace.current,
          );
          return;
        }
        _trialInFlight = true;
        _launchTask(msg, isTrial: true);

      case CircuitState.closed:
        _launchTask(msg, isTrial: false);
    }
  }

  void handleFailure<R>(_CallFailed<R> msg) {
    ctx.send(msg.replyTo, CircuitFailure(msg.error, msg.stackTrace));
    if (msg.wasTrial || state == CircuitState.halfOpen) {
      transitionTo(CircuitState.open);
    } else if (state == CircuitState.closed) {
      _consecutiveFailures++;
      if (_consecutiveFailures >= maxFailures) {
        transitionTo(CircuitState.open);
      }
    }
  }

  void handleSuccess<R>(_CallSucceeded<R> msg) {
    ctx.send(msg.replyTo, CircuitSuccess<R>(msg.value));
    if (msg.wasTrial || state == CircuitState.halfOpen) {
      transitionTo(CircuitState.closed);
    } else if (state == CircuitState.closed) {
      _consecutiveFailures = 0;
    }
  }

  void transitionTo(CircuitState next) {
    if (state == next) {
      return;
    }

    final prev = state;
    state = next;
    _cancelHalfOpenTimer();

    switch (next) {
      case CircuitState.open:
        _openedAt = ctx.system.now;
        _trialInFlight = false;
        _scheduleHalfOpenTimer();
      case CircuitState.closed:
        _consecutiveFailures = 0;
        _trialInFlight = false;
        _openedAt = null;
      case CircuitState.halfOpen:
        _trialInFlight = false;
    }

    ctx.system
        .log('[CircuitBreaker] ${ctx.self}: ${prev.name} -> ${next.name}');
    onStateChange?.call(prev, next);
  }

  void _cancelHalfOpenTimer() {
    _halfOpenTimer?.cancel();
    _halfOpenTimer = null;
  }

  void _launchTask<R>(ExecuteProtected<R> msg, {required bool isTrial}) {
    late final Future<R> future;
    try {
      final raw = msg.task();
      future = msg.timeout != null ? raw.timeout(msg.timeout!) : raw;
    } catch (err, st) {
      ctx.send(
        ctx.self,
        _CallFailed<R>(err, st, msg.replyTo, wasTrial: isTrial),
      );
      return;
    }

    ctx.pipeToSelf<R>(
      future,
      onSuccess: (val) {
        return _CallSucceeded<R>(val, msg.replyTo, wasTrial: isTrial);
      },
      onError: (err, st) {
        return _CallFailed<R>(err, st, msg.replyTo, wasTrial: isTrial);
      },
    );
  }

  void _rejectFast<R>(
    ActorRef<CircuitOutcome<R>> replyTo,
    Object error,
    StackTrace stackTrace,
  ) {
    ctx.send(replyTo, CircuitFailure(error, stackTrace));
  }

  Duration _remainingCooldown() {
    if (_openedAt == null) {
      return resetTimeout;
    }
    final elapsed = ctx.system.now - _openedAt!;
    final remaining = resetTimeout - elapsed;
    return remaining.isNegative ? Duration.zero : remaining;
  }

  void _scheduleHalfOpenTimer() {
    _cancelHalfOpenTimer();
    _halfOpenTimer = ctx.scheduleSelf(const _AttemptHalfOpen(), resetTimeout);
  }
}
