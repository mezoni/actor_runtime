/// Lightweight state tracker for functional [Behavior] actors.
///
/// Tracks the current [state], notifies [listen] subscribers on transitions,
/// executes state-scoped `onExit` cleanup callbacks when leaving a state, and
/// cleans up active state resources on [dispose].
final class BehaviorState<State> {
  State _state;
  void Function()? _onExit;
  final List<void Function(State previous, State current)> _listeners = [];
  bool _isDisposed = false;

  /// Creates a [BehaviorState] initialized to [initialState].
  ///
  /// The optional [onExit] callback is executed when transitioning away from
  /// [initialState] via [switchState], or when [dispose] is called if the
  /// state has not changed.
  BehaviorState(
    State initialState, {
    void Function()? onExit,
  })  : _state = initialState,
        _onExit = onExit;

  /// Whether [dispose] has been called.
  bool get isDisposed {
    return _isDisposed;
  }

  /// Current state value.
  State get state {
    return _state;
  }

  /// Runs the active state's `onExit` hook (if any) and clears all listeners.
  void dispose() {
    if (_isDisposed) {
      return;
    }

    _isDisposed = true;
    final exit = _onExit;
    _onExit = null;
    _listeners.clear();
    exit?.call();
  }

  /// Registers a listener invoked whenever [state] changes.
  ///
  /// Returns an idempotent disposer function to remove the listener.
  void Function() listen(
    void Function(State previous, State current) listener,
  ) {
    if (_isDisposed) {
      return () {};
    }

    _listeners.add(listener);
    var removed = false;
    return () {
      if (removed) {
        return;
      }

      removed = true;
      _listeners.remove(listener);
    };
  }

  /// Transitions to [nextState], running the previous state's `onExit` hook
  /// (if any), registering the new `onExit` hook, and notifying listeners.
  ///
  /// Does nothing if already disposed or if [nextState] equals [state].
  void switchState(
    State nextState, {
    void Function()? onExit,
  }) {
    if (_isDisposed || _state == nextState) {
      return;
    }

    final previous = _state;
    final exit = _onExit;
    _onExit = null;
    exit?.call();
    _state = nextState;
    _onExit = onExit;
    if (_listeners.isNotEmpty) {
      final snapshot = _listeners.toList(growable: false);
      for (var i = 0; i < snapshot.length; i++) {
        snapshot[i](previous, nextState);
      }
    }
  }
}
