import 'dart:async';

import '../actors.dart';

/// Creates a [Behavior<CircuitBreakerMsg>] implementing the 3-state
/// Circuit Breaker pattern (`closed` -> `open` -> `halfOpen`) to protect
/// downstream dependencies from cascading failures.
///
/// Coordinates failure tracking, cooldown timers, and trial probes inside
/// [ctx]:
/// - **Closed (`CircuitState.closed`):** Executes calls normally and
///   increments the consecutive failure counter on failure (resetting to `0`
///   on any success). Once consecutive failures reach [maxFailures], trips to
///   [CircuitState.open] and schedules a cooldown timer for [resetTimeout] on
///   the system scheduler clock.
/// - **Open (`CircuitState.open`):** Rejects incoming calls immediately
///   (fast-fail) without invoking the protected operation until
///   [resetTimeout] elapses, at which point it transitions to
///   [CircuitState.halfOpen].
/// - **Half-Open (`CircuitState.halfOpen`):** Permits a single trial probe
///   call to test downstream recovery while fast-failing concurrent calls; a
///   successful probe closes the circuit and resets failures, whereas a
///   failed probe immediately re-opens the circuit for another
///   [resetTimeout].
///
/// Invokes [onStateChange] on every state transition and cancels any pending
/// cooldown timer when the actor stops.
///
/// Throws an [ArgumentError] if [maxFailures] is less than `1` or
/// [resetTimeout] is zero or negative.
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

/// Ergonomic client facade wrapping an [ActorRef<CircuitBreakerMsg>] for
/// external callers (repositories, HTTP clients, UI controllers, or services).
///
/// Provides both callback-based ([execute]) and `Future`-based ([executeAsync])
/// execution wrappers, state inspection ([currentState]), and manual reset
/// ([reset]) without manually constructing [CircuitBreakerMsg] envelopes.
/// Inside actor [Behavior]s, send `ExecuteProtected`, `GetCircuitState`, or
/// `ResetCircuitBreaker` directly to [ref] via `ctx.ask` or `ctx.send`.
final class CircuitBreaker {
  /// [ActorSystem] hosting the underlying circuit-breaker actor and scheduling
  /// its cooldown timers.
  final ActorSystem system;

  /// Underlying [ActorRef<CircuitBreakerMsg>] for direct actor messaging or
  /// `DeathWatch` registration.
  final ActorRef<CircuitBreakerMsg> ref;

  /// Spawns a root-level [CircuitBreaker] actor named [name] inside [system]
  /// (defaults to `'CircuitBreaker'`).
  ///
  /// - [maxFailures]: number of consecutive operation failures required to
  ///   trip the circuit from [CircuitState.closed] to [CircuitState.open]
  ///   (defaults to `3`).
  /// - [resetTimeout]: cooldown duration the circuit remains open before
  ///   transitioning to [CircuitState.halfOpen] to permit a trial probe
  ///   (defaults to `5` seconds).
  /// - [onStateChange]: optional callback invoked synchronously whenever the
  ///   circuit transitions between [CircuitState] values.
  ///
  /// Throws an [ArgumentError] if [maxFailures] is less than `1` or
  /// [resetTimeout] is zero or negative.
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

  /// Queries the current [CircuitState] (`closed`, `open`, or `halfOpen`) of
  /// the underlying circuit-breaker actor for health checks, metrics, or UI
  /// indicators.
  Future<CircuitState> currentState() {
    return system.askAsync<CircuitBreakerMsg, CircuitState>(
      ref,
      GetCircuitState.new,
    );
  }

  /// Executes [task] through the circuit breaker in continuation-passing style
  /// (CPS) without allocating an extra [Completer], invoking [onSuccess] with
  /// the resolved value or [onError] if the operation fails, times out, or is
  /// rejected while the circuit is open.
  ///
  /// - When the circuit is [CircuitState.open] (or [CircuitState.halfOpen]
  ///   with a trial probe already in flight), [task] is **not** invoked and
  ///   [onError] is called immediately with a [CircuitBreakerOpenException].
  /// - If [timeout] elapses before the circuit breaker responds (defaults to
  ///   `30` seconds; pass `null` to disable), [onError] is invoked with a
  ///   [TimeoutException].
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

  /// Executes [task] through the circuit breaker and completes with its
  /// returned value [R].
  ///
  /// Coordinates call gating and failure tracking with the underlying actor:
  /// - **Fast-fail:** When the circuit is [CircuitState.open] (or
  ///   [CircuitState.halfOpen] with a trial probe already in flight), [task] is
  ///   **not** invoked and the returned [Future] fails immediately with a
  ///   [CircuitBreakerOpenException].
  /// - **Failure & timeout handling:** Rethrows any exception thrown by [task]
  ///   (counting it toward the consecutive failure threshold) or throws a
  ///   [TimeoutException] if [timeout] elapses before completion (defaults to
  ///   `30` seconds; pass `null` to disable).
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

  /// Manually forces the circuit breaker back to [CircuitState.closed],
  /// resetting the consecutive failure counter to zero and canceling any
  /// pending open-state cooldown timer.
  ///
  /// Useful for administrative recovery overrides or resetting circuit state
  /// between test scenarios.
  void reset() {
    system.send(ref, const ResetCircuitBreaker());
  }
}

/// Sealed base protocol for all control, query, and protected execution
/// messages accepted by a [CircuitBreaker] actor.
///
/// Implements [RequestMessage] so actor callers can dispatch commands via
/// `ctx.ask` across both local and remote actor boundaries.
sealed class CircuitBreakerMsg implements RequestMessage<CircuitBreakerMsg> {
  const CircuitBreakerMsg();
}

/// Exception thrown immediately (fast-fail) when invoking a protected
/// operation while the circuit breaker is in [CircuitState.open] (or while a
/// single trial probe is already in flight during [CircuitState.halfOpen]).
final class CircuitBreakerOpenException implements Exception {
  /// Name of the circuit breaker actor that rejected the call.
  final String breakerName;

  /// Estimated remaining cooldown duration before the circuit transitions to
  /// [CircuitState.halfOpen] and permits a trial probe.
  final Duration remainingCooldown;

  /// Creates a [CircuitBreakerOpenException] for [breakerName] with an
  /// optional [remainingCooldown] estimate.
  const CircuitBreakerOpenException(
    this.breakerName, {
    this.remainingCooldown = Duration.zero,
  });

  @override
  String toString() {
    return 'CircuitBreakerOpenException($breakerName is OPEN; retry after $remainingCooldown)';
  }
}

/// Failure variant of [CircuitOutcome] carrying the [error] and [stackTrace]
/// produced either by the rejected circuit ([CircuitBreakerOpenException]) or
/// by the underlying protected task.
final class CircuitFailure extends CircuitOutcome<Never> {
  /// Exception or error object captured during execution or fast-fail
  /// rejection.
  final Object error;

  /// Stack trace associated with [error].
  final StackTrace stackTrace;

  /// Creates a [CircuitFailure] wrapping [error] and [stackTrace].
  CircuitFailure(this.error, this.stackTrace);
}

/// Sealed result envelope returned to callers of [ExecuteProtected],
/// representing either [CircuitSuccess] or [CircuitFailure].
sealed class CircuitOutcome<R> {
  const CircuitOutcome();
}

/// Operating state of a [CircuitBreaker] state machine.
enum CircuitState {
  /// Normal operation: requests pass through to the downstream task and
  /// consecutive failures are counted toward `maxFailures`.
  closed,

  /// Tripped state: incoming requests fail fast immediately with
  /// [CircuitBreakerOpenException] without invoking the downstream task until
  /// `resetTimeout` elapses.
  open,

  /// Recovery trial state: permits a single probe request to test whether the
  /// downstream service has recovered while fast-failing concurrent calls.
  halfOpen,
}

/// Success variant of [CircuitOutcome] carrying the resolved [value] of type
/// [R] returned by the protected task.
final class CircuitSuccess<R> extends CircuitOutcome<R> {
  /// Resolved result returned by the protected task.
  final R value;

  /// Creates a [CircuitSuccess] wrapping [value].
  CircuitSuccess(this.value);
}

/// Requests protected execution of [task] through the circuit breaker,
/// replying to [replyTo] with a [CircuitOutcome<R>].
///
/// Primarily used by actor callers via `ctx.ask` when coordinating protected
/// asynchronous calls inside a [Behavior].
final class ExecuteProtected<R> extends CircuitBreakerMsg {
  /// Asynchronous operation to execute when the circuit permits calls.
  final Future<R> Function() task;

  @override
  final ActorRef<CircuitOutcome<R>> replyTo;

  /// Optional maximum execution duration before the request fails with a
  /// [TimeoutException].
  final Duration? timeout;

  /// Creates an [ExecuteProtected] command wrapping [task], [replyTo], and an
  /// optional [timeout].
  ExecuteProtected(this.task, this.replyTo, {this.timeout});

  /// Captures the reified generic type argument [R] so the circuit breaker
  /// behavior can invoke [fn] in a type-safe context without erasing [R].
  T captureType<T>(T Function<E>(ExecuteProtected<E> msg) fn) {
    return fn<R>(this);
  }

  @override
  ExecuteProtected<R> withReplyTo(ActorRef<Object?> replyTo) {
    return ExecuteProtected<R>(task, replyTo.castTo(), timeout: timeout);
  }
}

/// Queries the current [CircuitState] of the circuit breaker, replying to
/// [replyTo] with [CircuitState.closed], [CircuitState.open], or
/// [CircuitState.halfOpen].
final class GetCircuitState extends CircuitBreakerMsg {
  @override
  final ActorRef<CircuitState> replyTo;

  /// Creates a [GetCircuitState] query targeting [replyTo].
  GetCircuitState(this.replyTo);

  @override
  GetCircuitState withReplyTo(ActorRef<Object?> replyTo) {
    return GetCircuitState(replyTo.castTo());
  }
}

/// Fire-and-forget command that manually resets the circuit breaker back to
/// [CircuitState.closed], clearing consecutive failure counts and canceling
/// any active cooldown timer.
final class ResetCircuitBreaker extends CircuitBreakerMsg with NoReplyRequest {
  /// Creates a [ResetCircuitBreaker] command.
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
