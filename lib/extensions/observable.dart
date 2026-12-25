import 'dart:async';

/// Read-only reactive container holding a synchronous [value] and notifying
/// subscribers upon state transitions.
///
/// Provides both low-overhead synchronous callbacks via [listen] and an
/// interoperable broadcast [Stream] via [stream].
abstract interface class Observable<T> {
  /// Broadcast [Stream] emitting updated values whenever [value] changes.
  ///
  /// Created lazily on first access and automatically closed when the backing
  /// [MutableObservable] is disposed. Does not replay the current [value] to
  /// new stream listeners; read [value] synchronously or use [listen] with
  /// `fireImmediately: true` if an initial snapshot is required.
  Stream<T> get stream;

  /// The current value stored in this observable.
  T get value;

  /// Registers [onData] to be invoked synchronously whenever [value] changes,
  /// returning a disposer callback that cancels the subscription.
  ///
  /// If [fireImmediately] is `true`, invokes [onData] synchronously with the
  /// current [value] before registering the listener. If the listener disposes
  /// the observable during the immediate callback, registration is skipped.
  void Function() listen(
    void Function(T value) onData, {
    bool fireImmediately = false,
  });
}

/// Mutable implementation of [Observable] backed by synchronous listener
/// dispatch with a lazy broadcast [Stream] bridge.
///
/// Deduplicates consecutive equal assignments (`_value == newValue`) and guards
/// against re-entrant listener addition, removal, or disposal during dispatch.
final class MutableObservable<T> implements Observable<T> {
  T _value;

  final List<_ObservableSubscription<T>> _subscriptions = [];

  StreamController<T>? _streamController;

  bool _isDisposed = false;

  /// Creates a [MutableObservable] initialized with [_value].
  MutableObservable(this._value);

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
  T get value {
    return _value;
  }

  /// Updates the current [value] and synchronously notifies all active
  /// listeners if [newValue] differs from the previous value (`!=`).
  ///
  /// Has no effect if this observable has already been disposed or if
  /// `newValue == value`.
  set value(T newValue) {
    if (_isDisposed || _value == newValue) {
      return;
    }

    _value = newValue;
    if (_subscriptions.isEmpty) {
      return;
    }

    final snapshot = _subscriptions.toList(growable: false);
    for (var i = 0; i < snapshot.length; i++) {
      final entry = snapshot[i];
      if (!_isDisposed && !entry.isCancelled) {
        entry.onData(newValue);
      }
    }
  }

  /// Releases all active subscriptions and closes the lazy broadcast [stream],
  /// if created.
  ///
  /// Idempotent: subsequent calls after the first have no effect.
  void dispose() {
    if (_isDisposed) {
      return;
    }

    _isDisposed = true;
    for (var i = 0; i < _subscriptions.length; i++) {
      _subscriptions[i].isCancelled = true;
    }
    _subscriptions.clear();

    final controller = _streamController;
    if (controller != null && !controller.isClosed) {
      unawaited(controller.close());
    }
  }

  @override
  void Function() listen(
    void Function(T value) onData, {
    bool fireImmediately = false,
  }) {
    if (_isDisposed) {
      return _voidCallback;
    }

    if (fireImmediately) {
      onData(_value);
      if (_isDisposed) {
        return _voidCallback;
      }
    }

    final entry = _ObservableSubscription<T>(onData);
    _subscriptions.add(entry);
    return () => _cancelSubscription(entry);
  }

  void _cancelSubscription(_ObservableSubscription<T> entry) {
    if (entry.isCancelled) {
      return;
    }
    entry.isCancelled = true;
    _subscriptions.remove(entry);
  }

  static void _voidCallback() {}
}

final class _ObservableSubscription<T> {
  final void Function(T value) onData;
  bool isCancelled = false;

  _ObservableSubscription(this.onData);
}
