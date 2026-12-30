import 'dart:async';

import '../actors.dart';

/// Creates a [Behavior] implementing the 3-state Circuit Breaker pattern
/// (`closed` -> `open` -> `halfOpen`) to protect downstream dependencies from
/// cascading failures.
///
/// Coordinates failure tracking, cooldown timers, and trial probes inside
/// [ctx]:
/// - **Closed (`CircuitState.closed`):** Executes calls normally and
///   increments the consecutive failure counter on failure (resetting to `0`
///   on any success). Once consecutive failures reach [maxFailures], trips to
///   `CircuitState.open` and schedules a cooldown timer for [resetTimeout] on
///   the system scheduler clock.
/// - **Open (`CircuitState.open`):** Rejects incoming calls immediately
///   (fast-fail) without invoking the protected operation until
///   [resetTimeout] elapses, at which point it transitions to
///   `CircuitState.halfOpen`.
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
      case GetCircuitState():
        msg.reply(ctx, machine.state);

      case ResetCircuitBreaker():
        machine.transitionTo(CircuitState.closed);

      case _AttemptHalfOpen():
        machine.attemptHalfOpen();

      case ExecuteProtected():
        msg.captureType(machine.handleExecute);

      case _CallSucceeded():
        msg.captureType(machine.handleSuccess);

      case _CallFailed():
        msg.captureType(machine.handleFailure);
    }

    return Behavior.same();
  });
}

/// Client facade wrapping an [ActorRef] backed by a circuit-breaker behavior
/// for external callers (repositories, HTTP clients, UI controllers, or
/// services).
///
/// Provides both callback-based ([execute]) and `Future`-based ([executeAsync])
/// execution wrappers, state inspection ([currentState]), and manual reset
/// ([reset]) without manually constructing [CircuitBreakerMsg] envelopes.
/// Inside actor [Behavior]s, send `ExecuteProtected`, `GetCircuitState`, or
/// `ResetCircuitBreaker` directly to [ref] via `ctx.ask` or `ctx.send`.
final class CircuitBreaker {
  /// The [ActorSystem] hosting the underlying circuit-breaker actor and
  /// scheduling its cooldown timers.
  final ActorSystem system;

  /// The underlying [ActorRef] for direct [CircuitBreakerMsg] messaging or
  /// `DeathWatch` registration.
  final ActorRef<CircuitBreakerMsg> ref;

  /// Spawns a root-level circuit-breaker actor inside [system] and returns a
  /// [CircuitBreaker] facade bound to it.
  ///
  /// - [system]: The [ActorSystem] in which the circuit-breaker actor will be
  ///   spawned and supervised.
  /// - [name]: A unique name identifying the circuit-breaker actor within
  ///   [system] (defaults to `'CircuitBreaker'`).
  /// - [maxFailures]: Number of consecutive operation failures required to
  ///   trip the circuit from `CircuitState.closed` to `CircuitState.open`
  ///   (defaults to `3`).
  /// - [resetTimeout]: Cooldown duration the circuit remains open before
  ///   transitioning to `CircuitState.halfOpen` to permit a trial probe
  ///   (defaults to `5` seconds).
  /// - [onStateChange]: Optional callback invoked synchronously whenever the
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
  ///
  /// - [timeout]: Maximum duration to wait for the circuit-breaker actor to
  ///   respond before failing with a `TimeoutException`.
  Future<CircuitState> currentState(Duration timeout) {
    return system.askAsync<CircuitBreakerMsg, CircuitState>(
      ref,
      GetCircuitState(),
      timeout: timeout,
    );
  }

  /// Executes [task] through the circuit breaker in continuation-passing style
  /// (CPS) without allocating an extra `Completer`, invoking [onDone] with
  /// the resolved value of type [R] or [onError] if the operation fails, times
  /// out, or is rejected while the circuit is open.
  ///
  /// - When [context] is provided, the reply is correlated directly inside the
  ///   calling actor's mailbox via `ActorContext.ask` without spawning a
  ///   temporary responder actor, ensuring [onDone] and [onError] run safely on
  ///   the caller's actor thread. When omitted, `ActorSystem.ask` is used.
  /// - When the circuit is `CircuitState.open` (or `CircuitState.halfOpen`
  ///   with a trial probe already in flight), [task] is **not** invoked and
  ///   [onError] is called immediately with a [CircuitBreakerOpenException].
  /// - If [timeout] elapses before the circuit breaker responds, [onError] is
  ///   invoked with a `TimeoutException`.
  void execute<R>(
    Future<R> Function() task, {
    required void Function(R value) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    required Duration timeout,
    ActorContext<Object?>? context,
  }) {
    final request = ExecuteProtected<R>(task, timeout: timeout);
    void handleDone(CircuitOutcome<R> outcome) {
      switch (outcome) {
        case CircuitSuccess(:final value):
          onDone(value);

        case CircuitFailure(:final error, :final stackTrace):
          onError(error, stackTrace);
      }
    }

    if (context != null) {
      context.ask<CircuitBreakerMsg, CircuitOutcome<R>>(
        ref,
        request,
        timeout: timeout,
        onDone: handleDone,
        onError: onError,
      );

      return;
    }

    system.ask<CircuitBreakerMsg, CircuitOutcome<R>>(
      ref,
      request,
      timeout: timeout,
      onDone: handleDone,
      onError: onError,
    );
  }

  /// Executes [task] through the circuit breaker and completes with its
  /// returned value of type [R].
  ///
  /// Coordinates call gating and failure tracking with the underlying actor:
  /// - **Fast-fail:** When the circuit is `CircuitState.open` (or
  ///   `CircuitState.halfOpen` with a trial probe already in flight), [task] is
  ///   **not** invoked and the returned [Future] fails immediately with a
  ///   [CircuitBreakerOpenException].
  /// - **Failure & timeout handling:** Rethrows any exception thrown by [task]
  ///   (counting it toward the consecutive failure threshold) or throws a
  ///   `TimeoutException` if [timeout] elapses before completion.
  Future<R> executeAsync<R>(
    Future<R> Function() task, {
    required Duration timeout,
  }) async {
    final outcome = await system.askAsync<CircuitBreakerMsg, CircuitOutcome<R>>(
      ref,
      ExecuteProtected<R>(task, timeout: timeout),
      timeout: timeout,
    );

    return switch (outcome) {
      CircuitSuccess(:final value) => value,
      CircuitFailure(:final error, :final stackTrace) =>
        Error.throwWithStackTrace(error, stackTrace),
    };
  }

  /// Manually forces the circuit breaker back to `CircuitState.closed`,
  /// resetting the consecutive failure counter to zero and canceling any
  /// pending open-state cooldown timer.
  ///
  /// Useful for administrative recovery overrides or resetting circuit state
  /// between test scenarios.
  void reset() {
    system.send(ref, ResetCircuitBreaker());
  }
}

/// Sealed base protocol for all control, query, and protected execution
/// messages accepted by a [CircuitBreaker] actor.
///
/// Implements [IMessageEnvelope] so actor callers can dispatch commands via
/// `ask` across local, isolate, and remote actor boundaries.
sealed class CircuitBreakerMsg implements IMessageEnvelope {}

/// Exception thrown immediately (fast-fail) when invoking a protected
/// operation while the circuit breaker is in `CircuitState.open` (or while a
/// single trial probe is already in flight during `CircuitState.halfOpen`).
final class CircuitBreakerOpenException implements Exception {
  /// Name of the circuit breaker actor that rejected the call.
  final String breakerName;

  /// Estimated remaining cooldown duration before the circuit transitions to
  /// `CircuitState.halfOpen` and permits a trial probe.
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
  /// Base constructor for [CircuitOutcome] variants.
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
/// replying to the caller with a [CircuitOutcome] of type [R].
///
/// Primarily used by actor callers via `ask` when coordinating protected
/// asynchronous calls inside a [Behavior].
final class ExecuteProtected<R> extends CircuitBreakerMsg
    with MessageEnvelope<CircuitBreakerMsg, CircuitOutcome<R>> {
  /// Asynchronous operation to execute when the circuit permits calls.
  final Future<R> Function() task;

  /// Optional maximum execution duration before the request fails with a
  /// [TimeoutException].
  final Duration? timeout;

  /// Creates an [ExecuteProtected] command wrapping [task] and an optional
  /// [timeout].
  ExecuteProtected(this.task, {this.timeout});

  /// Captures the reified generic type argument [R] so the circuit breaker
  /// behavior can invoke [fn] in a type-safe context without erasing [R].
  T captureType<T>(T Function<E>(ExecuteProtected<E> msg) fn) {
    return fn<R>(this);
  }
}

/// Queries the current [CircuitState] of the circuit breaker, replying to
/// the caller with `CircuitState.closed`, `CircuitState.open`, or
/// `CircuitState.halfOpen`.
final class GetCircuitState extends CircuitBreakerMsg
    with MessageEnvelope<CircuitBreakerMsg, CircuitState> {
  /// Creates a [GetCircuitState] query.
  GetCircuitState();
}

/// Fire-and-forget command that manually resets the circuit breaker back to
/// `CircuitState.closed`, clearing consecutive failure counts and canceling
/// any active cooldown timer.
final class ResetCircuitBreaker extends CircuitBreakerMsg
    with MessageEnvelope<CircuitBreakerMsg, void> {
  /// Creates a [ResetCircuitBreaker] command.
  ResetCircuitBreaker();
}

final class _AttemptHalfOpen extends CircuitBreakerMsg
    with MessageEnvelope<CircuitBreakerMsg, void> {
  _AttemptHalfOpen();
}

final class _CallFailed<R> extends CircuitBreakerMsg
    with MessageEnvelope<CircuitBreakerMsg, void> {
  final Object error;

  final StackTrace stackTrace;

  final ExecuteProtected<R> request;

  final bool wasTrial;

  _CallFailed(
    this.error,
    this.stackTrace,
    this.request, {
    required this.wasTrial,
  });

  T captureType<T>(T Function<E>(_CallFailed<E> msg) fn) {
    return fn<R>(this);
  }
}

final class _CallSucceeded<R> extends CircuitBreakerMsg
    with MessageEnvelope<CircuitBreakerMsg, void> {
  final R value;

  final ExecuteProtected<R> request;

  final bool wasTrial;

  _CallSucceeded(this.value, this.request, {required this.wasTrial});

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
          msg,
          CircuitBreakerOpenException(
            ctx.self.name,
            remainingCooldown: _remainingCooldown(),
          ),
          StackTrace.current,
        );

      case CircuitState.halfOpen:
        if (_trialInFlight) {
          _rejectFast(
            msg,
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
    msg.request.reply(ctx, CircuitFailure(msg.error, msg.stackTrace));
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
    msg.request.reply(ctx, CircuitSuccess<R>(msg.value));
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
        _CallFailed<R>(err, st, msg, wasTrial: isTrial),
      );
      return;
    }

    ctx.pipeToSelf<R>(
      future,
      onDone: (val) {
        return _CallSucceeded<R>(val, msg, wasTrial: isTrial);
      },
      onError: (err, st) {
        return _CallFailed<R>(err, st, msg, wasTrial: isTrial);
      },
    );
  }

  void _rejectFast<R>(
    ExecuteProtected<R> request,
    Object error,
    StackTrace stackTrace,
  ) {
    request.reply(ctx, CircuitFailure(error, stackTrace));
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
    _halfOpenTimer = ctx.scheduleSelf(_AttemptHalfOpen(), resetTimeout);
  }
}
