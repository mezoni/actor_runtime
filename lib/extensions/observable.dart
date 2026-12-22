import 'dart:async';

/// Read-only reactive container holding a synchronous [value] and notifying
/// subscribers upon changes.
abstract interface class Observable<T> {
  /// The current value stored in this observable.
  T get value;

  /// Broadcast [Stream] emitting updated values whenever [value] changes.
  ///
  /// Created lazily on first access and automatically closed when the backing
  /// [MutableObservable] is disposed.
  Stream<T> get stream;

  /// Registers [onData] to be invoked synchronously whenever [value] changes,
  /// returning a disposer function that cancels the subscription.
  ///
  /// If [fireImmediately] is `true`, invokes [onData] synchronously with the
  /// current [value] before registering the listener.
  void Function() listen(
    void Function(T value) onData, {
    bool fireImmediately = false,
  });
}

/// Mutable implementation of [Observable] backed by synchronous listener
/// dispatch with a lazy broadcast [Stream] bridge.
final class MutableObservable<T> implements Observable<T> {
  T _value;

  final List<void Function(T value)> _listeners = [];

  StreamController<T>? _streamController;

  bool _isDisposed = false;

  /// Creates a [MutableObservable] initialized with [_value].
  MutableObservable(this._value);

  @override
  T get value => _value;

  /// Updates the current [value] and synchronously notifies all active
  /// listeners if [newValue] differs from the previous value (`!=`).
  ///
  /// Has no effect if this observable has already been disposed.
  set value(T newValue) {
    if (_isDisposed || _value == newValue) {
      return;
    }

    _value = newValue;
    if (_listeners.isEmpty) {
      return;
    }

    final snapshot = _listeners.toList(growable: false);
    for (var i = 0; i < snapshot.length; i++) {
      snapshot[i](newValue);
    }
  }

  @override
  Stream<T> get stream {
    var controller = _streamController;
    if (controller != null) {
      return controller.stream;
    }

    void Function()? disposeListener;
    controller = StreamController<T>.broadcast(
      onListen: () {
        disposeListener = listen((val) {
          if (!controller!.isClosed) {
            controller.add(val);
          }
        });
      },
      onCancel: () {
        disposeListener?.call();
        disposeListener = null;
      },
    );

    if (_isDisposed) {
      unawaited(controller.close());
    }

    _streamController = controller;
    return controller.stream;
  }

  @override
  void Function() listen(
    void Function(T value) onData, {
    bool fireImmediately = false,
  }) {
    if (_isDisposed) {
      return _noop;
    }

    if (fireImmediately) {
      onData(_value);
      if (_isDisposed) {
        return _noop;
      }
    }

    _listeners.add(onData);
    return () {
      _listeners.remove(onData);
    };
  }

  /// Releases all listeners and closes the lazy broadcast [stream], if created.
  ///
  /// Idempotent: subsequent calls after the first have no effect.
  void dispose() {
    if (_isDisposed) {
      return;
    }

    _isDisposed = true;
    _listeners.clear();

    final controller = _streamController;
    if (controller != null && !controller.isClosed) {
      unawaited(controller.close());
    }
  }

  static void _noop() {}
}
