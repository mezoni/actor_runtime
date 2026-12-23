import 'dart:async';

import '../../actors.dart';
import '../../extensions/abort_controller.dart';
import '../../extensions/observable.dart';

/// A declarative base class for authoring finite state machine (FSM) actor
/// logic.
///
/// In the Actor Model, a [Behavior] is a function that defines how an actor
/// reacts to an incoming message and specifies the behavior for the next
/// message. [FsmBehaviorLogic] bridges this pure message-driven model with
/// structured state machine primitives—explicit [state] transitions via
/// [Observable], [data] access, state lifecycle hooks (`entry`, `action`,
/// `exit`), and state-scoped [invoke] tasks—without requiring manual `Behavior`
/// plumbing on every transition.
///
/// Subclasses implement [process] (typically using an exhaustive `switch` over
/// a `sealed` [Msg] hierarchy) and trigger state changes via [switchState].
/// Callers then materialize an instance into a runtime [Behavior] via
/// [toBehavior] when spawning the actor.
///
/// State transitions are driven strictly by incoming messages; [initialState]
/// serves solely as the starting marker before the first message arrives.
abstract class FsmBehaviorLogic<Msg, Data, State> {
  /// The actor execution context providing access to [self], child spawning,
  /// timers, and runtime services.
  final ActorContext<Msg> context;

  /// The starting state of the machine before the first message is processed.
  final State initialState;

  final List<AbortController> _abortControllers = [];

  final List<Future<void>> _invocations = [];

  final List<Timer> _invocationTimers = [];

  bool _isInvokeAllowed = false;

  bool _isProcessed = false;

  void Function()? _onStateExit;

  final MutableObservable<State> _state;

  void _cancelInvocations() {
    for (var i = 0; i < _invocationTimers.length; i++) {
      _invocationTimers[i].cancel();
    }

    _invocationTimers.clear();
    for (var i = 0; i < _abortControllers.length; i++) {
      _abortControllers[i].abort();
    }

    _abortControllers.clear();
    _invocations.clear();
  }

  /// Starts [invocation] and binds it to the lifetime of the current state.
  ///
  /// May only be called inside the `action` callback of [switchState].
  /// All registered invocations receive an abort signal via [AbortSignal] when
  /// leaving the state or when the actor terminates.
  ///
  /// If the state is still active when [invocation] completes, invokes [onDone]
  /// with the resolved value or [onError] if an error occurred. If [onError] is
  /// omitted, any error is silently ignored.
  ///
  /// **Callback contract:** [onDone] and [onError] execute asynchronously
  /// outside `process(message)`. Do not call [switchState] directly inside
  /// them—dispatch a message via [sendToSelf] instead.
  void invoke<T>(
    Future<T> Function(AbortSignal signal) invocation, {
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

    if (timeout != null && onTimeout == null) {
      throw ArgumentError.value(
        onTimeout,
        'onTimeout',
        'onTimeout must be provided when timeout is specified.',
      );
    }

    final controller = AbortController();
    final signal = controller.signal;
    _abortControllers.add(controller);

    Timer? timer;
    if (timeout != null) {
      final scheduler = context.scheduler;
      timer = scheduler.schedule(timeout, () {
        if (signal.isAborted || _isStopped) {
          return;
        }

        controller.abort();
        onTimeout?.call();
      });
      _invocationTimers.add(timer);
    }

    final future = invocation(signal).then<void>(
      (value) {
        timer?.cancel();
        if (signal.isAborted || _isStopped) {
          return;
        }

        onDone?.call(value);
      },
      onError: (Object error, StackTrace stackTrace) {
        timer?.cancel();
        if (signal.isAborted || _isStopped) {
          return;
        }

        onError?.call(error, stackTrace);
      },
    );

    _invocations.add(future);
  }

  bool _isStopped = false;

  bool _isSwitching = false;

  /// Creates an [FsmBehaviorLogic] bound to [context] starting in [initialState].
  FsmBehaviorLogic({
    required this.context,
    required this.initialState,
  }) : _state = MutableObservable<State>(initialState);

  /// The state-associated data object exposed by the subclass.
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

  /// Optional lifecycle hook invoked once when the actor terminates, after
  /// active invocations are aborted and the current state's `exit` callback
  /// has run.
  void onStop() {}

  /// Processes an incoming [message] and returns the resulting [Behavior]
  /// directive.
  ///
  /// Must return [Behavior.same()], [Behavior.ignored()],
  /// [Behavior.unhandled()], or [Behavior.stopped()].
  Behavior<Msg> process(Msg message);

  /// Asynchronously sends [message] to [self] after [delay] (defaults to
  /// [Duration.zero]).
  ///
  /// Does nothing if the behavior has already stopped.
  void sendToSelf(
    Msg message, {
    Duration delay = Duration.zero,
  }) {
    if (_isStopped) {
      return;
    }

    context.send(self, message, delay: delay);
  }

  /// Transitions the machine to [state] and executes the state lifecycle in
  /// order:
  /// 1. Aborts all active invocations started in the previous state.
  /// 2. Invokes the previous state's `exit` callback, if any.
  /// 3. Updates [state], registers [exit], and synchronously notifies
  ///    listeners.
  /// 4. Invokes [entry], if provided.
  /// 5. Invokes [action], if provided (the only scope where [invoke] is
  ///    permitted).
  ///
  /// Throws a [StateError] if called outside [process], recursively during an
  /// active transition, or after the behavior has stopped.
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
          for (var i = 0; i < _invocations.length; i++) {
            _invocations[i].ignore();
          }
        }
      }
    } finally {
      _isSwitching = false;
    }
  }

  /// Builds a runtime [Behavior] backed by [process] and wired to clean up
  /// state resources on termination.
  Behavior<Msg> toBehavior() {
    return Behavior(_process, onStop: _onStop);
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
