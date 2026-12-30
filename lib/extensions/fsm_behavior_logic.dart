import 'dart:async';

import 'package:meta/meta.dart';

import '../actors.dart';
import 'abort_controller.dart';
import 'invoke.dart';
import 'observable.dart';

/// Base class for implementing finite state machine (FSM) actor logic driven by
/// incoming messages of type [Msg], managing contextual [Data] across discrete
/// [State] values.
///
/// Processes all incoming messages in a single [process] handler with built-in
/// state tracking and lifecycle hooks:
/// - **Unified message handling & state switching:** Handle all [Msg] events in
///   [process] and change [State] via [switchState] with optional `entry`,
///   `action`, and `exit` hooks.
/// - **External state observation:** Provides [state] as an [Observable] so
///   external consumers can subscribe to state changes.
/// - **State-scoped async tasks:** Run asynchronous computations via [invoke]
///   that remain active only while the current state is active and are
///   automatically aborted when the state changes or the actor stops.
///
/// As a best practice, trigger state changes via [switchState] directly inside
/// [process] in response to incoming messages.
abstract class FsmBehaviorLogic<Msg, Data, State> {
  /// The actor execution context providing access to [self], child spawning,
  /// timers, and runtime services.
  final ActorContext<Msg> context;

  /// The starting state of the machine before the first message is processed.
  final State initialState;

  AbortController? _stateAbortController;

  bool _isInvokeAllowed = false;

  bool _isProcessed = false;

  bool _isBuilt = false;

  void Function()? _onStateExit;

  final MutableObservable<State> _state;

  bool _isStopped = false;

  bool _isSwitching = false;

  /// Creates an [FsmBehaviorLogic] bound to [context] starting in [initialState].
  FsmBehaviorLogic({
    required this.context,
    required this.initialState,
  }) : _state = MutableObservable<State>(initialState);

  /// The contextual [Data] instance managed by the subclass.
  Data get data;

  /// The [ActorRef] of the actor executing this behavior logic.
  ActorRef<Msg> get self {
    return context.self;
  }

  /// Read-only reactive observable tracking the current [State] of the machine.
  ///
  /// Updated exclusively through [switchState] and automatically disposed when
  /// the actor terminates.
  Observable<State> get state {
    return _state;
  }

  /// Starts an asynchronous [invocation] bound to the lifetime of the current
  /// state.
  ///
  /// May only be called inside the `action` callback of [switchState].
  /// Passes an [AbortSignal] to [invocation] that automatically aborts if the
  /// machine leaves the current state or the actor terminates while the
  /// computation is still in flight.
  ///
  /// If the state is still active when [invocation] settles:
  /// - Calls [onDone] with the resolved value of type [T] on success.
  /// - Calls [onTimeout] (or [onError] with a `TimeoutException` if [onTimeout]
  ///   is omitted) if [timeout] elapses before completion.
  /// - Calls [onError] with the error and stack trace on failure; if [onError]
  ///   is omitted, the error is ignored.
  ///
  /// **Callback contract:** [onDone], [onError], and [onTimeout] execute
  /// asynchronously outside [process]. Do not call [switchState] directly
  /// inside them—dispatch a message via [sendToSelf] instead so state changes
  /// stay serialized through the actor mailbox.
  ///
  /// - [invocation]: Asynchronous task receiving a state-scoped [AbortSignal].
  /// - [name]: Optional diagnostic label identifying this invocation.
  /// - [timeout]: Optional maximum duration before aborting the task and
  ///   triggering timeout handling.
  /// - [onDone]: Optional callback invoked with the resolved [T] result while
  ///   the owning state is still active.
  /// - [onError]: Optional callback invoked if [invocation] fails while the
  ///   owning state is still active.
  /// - [onTimeout]: Optional callback invoked if [timeout] expires while the
  ///   owning state is still active.
  void invoke<T>(
    Future<T> Function(AbortSignal signal) invocation, {
    String? name,
    Duration? timeout,
    void Function(T value)? onDone,
    void Function(Object error, StackTrace stackTrace)? onError,
    void Function()? onTimeout,
  }) {
    if (!_isInvokeAllowed) {
      throw StateError(
        'invoke() can only be called inside the action callback of switchState().',
      );
    }

    final signal = (_stateAbortController ??= AbortController()).signal;
    Invoke<void, T>(
      name: name,
      arg: null,
      fn: (s, _) => invocation(s),
      signal: signal,
      timeout: timeout,
      schedule: context.scheduler.schedule,
      onDone: onDone,
      onError: onError,
      onTimeout: onTimeout,
    );
  }

  /// Optional lifecycle hook invoked once when the actor terminates, after
  /// active invocations are aborted and the current state's `exit` callback
  /// has run.
  @protected
  void onStop() {}

  /// The core message handler and central execution loop of the state machine.
  ///
  /// Every incoming [message] is dispatched here. Subclasses implement this
  /// method to define the machine's behavior—matching on [message] and the
  /// current `state.value`, updating [data], and triggering state changes via
  /// [switchState].
  ///
  /// Returns a [Behavior] directive governing how the actor handles [message]
  /// and proceeds:
  /// - `Behavior.same()`: Keep the current behavior active.
  /// - `Behavior.unhandled()`: Signal that [message] is not applicable in the
  ///   current state.
  /// - `Behavior.ignored()`: Acknowledge and ignore [message] without warning.
  /// - `Behavior.stopped()`: Stop the actor, aborting active invocations and
  ///   running the current state's `exit` hook.
  Behavior<Msg> process(Msg message);

  /// Convenience helper for sending [message] to [self] after [delay]
  /// (defaults to [Duration.zero]).
  ///
  /// Commonly used inside asynchronous [invoke] callbacks (`onDone`, `onError`,
  /// `onTimeout`) to feed results back into [process] through the actor's
  /// mailbox rather than mutating state or calling [switchState] directly from
  /// an async callback.
  ///
  /// Does nothing if the machine has already stopped.
  ///
  /// - [message]: The message of type [Msg] to enqueue into [self]'s mailbox.
  /// - [delay]: Optional delay before delivering [message] (defaults to
  ///   [Duration.zero]).
  void sendToSelf(
    Msg message, {
    Duration delay = Duration.zero,
  }) {
    if (_isStopped) {
      return;
    }

    context.send(self, message, delay: delay);
  }

  /// Transitions the machine to [state] and executes the state lifecycle hooks
  /// in deterministic order:
  /// 1. Aborts all active [invoke] tasks started in the previous state.
  /// 2. Runs the previous state's `exit` callback, if one was registered.
  /// 3. Updates the reactive `state` observable to [state], stores the new
  ///    [exit] hook, and synchronously notifies external `state` listeners.
  /// 4. Runs [entry], if provided.
  /// 5. Runs [action], if provided (the only scope where calling [invoke] is
  ///    permitted).
  ///
  /// Throws a [StateError] if called outside [process], recursively while a
  /// state transition is already in progress, or after the machine has stopped.
  ///
  /// - [state]: The target [State] to enter.
  /// - [entry]: Optional setup callback executed immediately after entering
  ///   [state] (typically used to initialize or reset [data] fields).
  /// - [action]: Optional callback executed after [entry] to launch
  ///   state-scoped side effects or asynchronous [invoke] tasks.
  /// - [exit]: Optional cleanup callback registered for [state] and invoked
  ///   when the machine later leaves [state] or stops.
  void switchState(
    State state, {
    void Function()? entry,
    void Function()? action,
    void Function()? exit,
  }) {
    if (_isStopped) {
      throw StateError(
        'Cannot call switchState(): FsmBehaviorLogic has already stopped.',
      );
    }

    if (!_isProcessed) {
      throw StateError(
        'Cannot call switchState() outside of process(message).',
      );
    }

    if (_isSwitching) {
      throw StateError(
        'Cannot call switchState() recursively while a state transition is already in progress.',
      );
    }

    _isSwitching = true;
    try {
      _cancelInvocations();
      final previousExit = _onStateExit;
      _onStateExit = null;
      previousExit?.call();
      _onStateExit = exit;
      _state.value = state;
      entry?.call();
      if (action != null) {
        _isInvokeAllowed = true;
        try {
          action();
        } finally {
          _isInvokeAllowed = false;
        }
      }
    } finally {
      _isSwitching = false;
    }
  }

  /// Builds a runtime [Behavior] bound to [context] from this state machine
  /// logic.
  ///
  /// Connects incoming actor messages to [process] and registers a termination
  /// hook on [context] so active [invoke] tasks are aborted, the current
  /// state's `exit` hook runs, [onStop] is invoked, and the reactive [state]
  /// observable is disposed when the actor stops.
  ///
  /// Throws a [StateError] if called more than once on the same instance.
  Behavior<Msg> toBehavior() {
    if (_isBuilt) {
      throw StateError(
          'toBehavior() has already been called on this instance.');
    }

    _isBuilt = true;
    context.onStop(_onStop);
    return Behavior(_process);
  }

  void _cancelInvocations() {
    final controller = _stateAbortController;
    _stateAbortController = null;
    controller?.abort();
  }

  void _onStop() {
    if (_isStopped) {
      return;
    }

    _isStopped = true;
    try {
      _cancelInvocations();
      final exit = _onStateExit;
      _onStateExit = null;
      exit?.call();
      onStop();
    } finally {
      _state.dispose();
    }
  }

  Behavior<Msg> _process(Msg message) {
    if (_isProcessed) {
      throw StateError(
        'Cannot process message "$message" recursively while another message is already being processed.',
      );
    }

    if (_isStopped) {
      throw StateError(
        'Cannot process message "$message": FsmBehaviorLogic has already stopped.',
      );
    }

    _isProcessed = true;
    try {
      final next = process(message);
      switch (next.kind) {
        case BehaviorKind.same:
        case BehaviorKind.ignored:
        case BehaviorKind.unhandled:
        case BehaviorKind.stopped:
          return next;
        default:
          throw StateError(
            'Behavior kind "${next.kind}" is not supported in FsmBehaviorLogic. '
            'Return Behavior.same(), Behavior.ignored(), Behavior.unhandled(), or Behavior.stopped().',
          );
      }
    } finally {
      _isProcessed = false;
    }
  }
}
