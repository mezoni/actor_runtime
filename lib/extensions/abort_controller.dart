/// Coordinates cooperative cancellation of asynchronous operations via an
/// associated [AbortSignal].
final class AbortController {
  /// The signal associated with this controller.
  final AbortSignal signal;

  /// Creates an [AbortController] with an associated [AbortSignal].
  AbortController() : signal = AbortSignal._();

  /// Transitions [signal] into the aborted state with [exception] (defaults to
  /// [AbortException]) and synchronously notifies all registered listeners.
  ///
  /// Subsequent calls after the first have no effect.
  void abort([Exception? exception]) {
    signal._abort(exception ?? const AbortException());
  }
}

/// Default [Exception] thrown or delivered when an operation is canceled via
/// `AbortController.abort` without a custom exception.
final class AbortException implements Exception {
  /// Optional human-readable description of why the operation was aborted.
  final String? message;

  /// Creates an [AbortException] with an optional diagnostic [message].
  const AbortException([this.message]);

  @override
  String toString() {
    if (message == null) {
      return 'AbortException';
    }

    return 'AbortException: $message';
  }
}

/// Cancellation signal associated with an [AbortController] that notifies
/// operations when cancellation is requested.
final class AbortSignal {
  static const void Function() _noop = _voidCallback;

  Exception? _exception;

  final List<void Function(Exception exception)> _listeners = [];

  AbortSignal._();

  /// The cancellation [Exception] passed to `AbortController.abort`, or `null`
  /// if this signal has not been aborted yet.
  Exception? get exception {
    return _exception;
  }

  /// Whether `AbortController.abort` has been triggered on the owning
  /// controller.
  bool get isAborted {
    return _exception != null;
  }

  /// Registers a [listener] callback to run when this signal aborts, passing
  /// the cancellation [Exception] as its argument and returning a disposer
  /// function that unregisters the listener.
  ///
  /// If this signal is already aborted, [listener] is invoked synchronously
  /// with the abort exception before returning a no-op disposer.
  ///
  /// **Listener contract:** [listener] executes synchronously during
  /// `AbortController.abort`. Keep it lightweight and non-throwing.
  void Function() listen(void Function(Exception exception) listener) {
    final exception = _exception;
    if (exception != null) {
      listener(exception);
      return _noop;
    }

    _listeners.add(listener);
    return () {
      _listeners.remove(listener);
    };
  }

  /// Throws the cancellation [Exception] if [isAborted] is `true`; otherwise
  /// does nothing.
  void throwIfAborted() {
    final exception = _exception;
    if (exception == null) {
      return;
    }

    throw exception;
  }

  void _abort(Exception exception) {
    if (_exception != null) {
      return;
    }

    _exception = exception;
    if (_listeners.isEmpty) {
      return;
    }

    final listeners = _listeners.toList(growable: false);
    _listeners.clear();
    for (var i = 0; i < listeners.length; i++) {
      listeners[i](exception);
    }
  }

  static void _voidCallback() {}
}
