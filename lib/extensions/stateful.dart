import 'dart:async';

import '../actors.dart';

final Expando<_StatefulSubscriptionHub<Object?>> _hubs =
    Expando<_StatefulSubscriptionHub<Object?>>('_statefulHubs');

/// Creates a [Behavior] implementing a strict Unidirectional Data Flow (UDF)
/// that manages an immutable [State] driven by incoming commands of type [Cmd].
///
/// Well-suited for Model-View-Intent (MVI) and Bloc / StateNotifier-style
/// architectures. On each received command, [onCommand] is invoked synchronously
/// with the current [ActorContext], the active [State], and the incoming [Cmd]
/// to compute the next state.
///
/// - [ctx]: The [ActorContext] associated with the actor executing this behavior.
/// - [initialState]: The starting state before any commands are processed.
/// - [onCommand]: A synchronous [StateTransition] function that produces the
///   next [State] from the current state and an incoming [Cmd].
/// - [emitOnlyOnChange]: When `true` (default), observers are notified only if
///   the newly computed state is not equal (`!=`) to the previous state.
/// - [replayCurrent]: When `true` (default), newly attached observers
///   immediately receive the current state snapshot upon subscription.
/// - [onStop]: An optional callback invoked when the actor stops or terminates.
///
/// See also:
/// - `spawnStateful`, a convenience extension method for spawning an actor
///   with this behavior
Behavior<Cmd> createStatefulBehavior<Cmd, State>(
  ActorContext<Cmd> ctx, {
  required State initialState,
  required StateTransition<Cmd, State> onCommand,
  bool emitOnlyOnChange = true,
  bool replayCurrent = true,
  void Function()? onStop,
}) {
  final hub = _StatefulSubscriptionHub<State>(
    initialState: initialState,
    replayCurrent: replayCurrent,
  );

  _hubs[ctx.self] = hub;
  final machine = _StatefulMachine<Cmd, State>(
    ctx,
    hub: hub,
    onCommand: onCommand,
    emitOnlyOnChange: emitOnlyOnChange,
  );

  ctx.onStop(() {
    _hubs[ctx.self] = null;
    try {
      onStop?.call();
    } finally {
      hub.dispose();
    }
  });

  return Behavior<Cmd>((cmd) {
    machine.handleCommand(cmd);
    return Behavior.same();
  });
}

/// Converts an [ActorObserver]-based subscription factory into a lazy,
/// single-subscription Dart [Stream] of type [S].
///
/// The underlying subscription is deferred until a listener attaches to the
/// returned [Stream]. Once listened to, [subscribe] is invoked with a bridging
/// [ActorObserver] that forwards data, error, and completion events into the
/// stream:
///
/// - `onData` emits values of type [S] into the stream while it remains open.
/// - `onError` forwards errors and optional stack traces to stream listeners.
/// - `onComplete` closes the stream cleanly.
///
/// When the stream subscription is canceled, `unsubscribe()` is automatically
/// called on the underlying [ActorSubscription] to release resources.
///
/// - [subscribe]: A factory function that registers the provided
///   [ActorObserver] and returns an [ActorSubscription] handle for cleanup.
Stream<S> toActorStream<S>(
  ActorSubscription Function(ActorObserver<S> observer) subscribe,
) {
  late final StreamController<S> controller;
  ActorSubscription? subscription;
  controller = StreamController<S>(
    onListen: () {
      subscription = subscribe(
        ActorObserver<S>(
          onData: (state) {
            if (!controller.isClosed) {
              controller.add(state);
            }
          },
          onError: (err, [st]) {
            if (!controller.isClosed) {
              controller.addError(err, st);
            }
          },
          onComplete: () {
            if (!controller.isClosed) {
              unawaited(controller.close());
            }
          },
        ),
      );
    },
    onCancel: () {
      subscription?.unsubscribe();
      subscription = null;
    },
  );

  return controller.stream;
}

/// A synchronous state-transition function that computes the next [State] from
/// the current [state] and an incoming [command].
///
/// Used in Unidirectional Data Flow (UDF) / Model-View-Intent (MVI) stateful
/// behaviors to process commands deterministically.
///
/// - [ctx]: The [ActorContext] of the actor handling the command, providing
///   access to actor lifecycle and messaging capabilities.
/// - [state]: The current immutable state before processing [command].
/// - [command]: The incoming command or intent of type [Cmd] to apply.
///
/// Returns the next [State] instance. Returning a state equal (`==`) to
/// [state] allows change-deduplicating observers to skip notifications.
typedef StateTransition<Cmd, State> = State Function(
  ActorContext<Cmd> ctx,
  State state,
  Cmd command,
);

/// A lightweight, zero-allocation observer contract for receiving pushed values
/// of type [D], errors, and completion signals from a reactive actor without
/// coupling the actor's core loop to Dart [Stream]s.
///
/// Used by push-based subscription APIs (`subscribeState` and `selectState`)
/// to deliver synchronous updates directly to listeners.
final class ActorObserver<D> {
  /// Invoked when a new value of type [D] is emitted by the actor.
  final void Function(D data) onData;

  /// Optional callback invoked when an unhandled error occurs during state
  /// processing or observation.
  final void Function(Object error, [StackTrace? stackTrace])? onError;

  /// Optional callback invoked once when the observed actor stops or
  /// terminates and no further values will be emitted.
  final void Function()? onComplete;

  /// Creates an [ActorObserver] with the required [onData] handler and
  /// optional [onError] and [onComplete] callbacks.
  ActorObserver({
    required this.onData,
    this.onError,
    this.onComplete,
  });
}

/// A subscription handle returned when observing a reactive actor, allowing
/// the caller to detach its [ActorObserver] cleanly.
///
/// Calling [unsubscribe] is idempotent: subsequent calls after the initial
/// disposal have no effect.
final class ActorSubscription {
  static const void Function() _noop = _voidCallback;

  bool _isDisposed = false;
  final void Function() _unsubscribe;

  /// Creates an active [ActorSubscription] that invokes [_unsubscribe] once
  /// upon disposal.
  ActorSubscription(this._unsubscribe);

  /// Creates an already-disposed [ActorSubscription] whose [isDisposed] flag
  /// is `true` and whose [unsubscribe] method is a no-op.
  ///
  /// Useful when attempting to subscribe to an actor that has already stopped
  /// or does not exist.
  ActorSubscription.disposed()
      : _isDisposed = true,
        _unsubscribe = _noop;

  /// Whether this subscription has already been disposed via [unsubscribe].
  bool get isDisposed {
    return _isDisposed;
  }

  /// Detaches the underlying [ActorObserver] and releases associated resources.
  ///
  /// If [isDisposed] is already `true`, this method returns immediately without
  /// invoking the teardown callback again.
  void unsubscribe() {
    if (_isDisposed) {
      return;
    }

    _isDisposed = true;
    _unsubscribe();
  }

  static void _voidCallback() {}
}

final class _ObserverEntry<State> {
  final ActorObserver<State> observer;
  bool active = true;

  _ObserverEntry(this.observer);
}

final class _StatefulMachine<Cmd, State> {
  final ActorContext<Cmd> ctx;
  final _StatefulSubscriptionHub<State> hub;
  final StateTransition<Cmd, State> onCommand;
  final bool emitOnlyOnChange;

  _StatefulMachine(
    this.ctx, {
    required this.hub,
    required this.onCommand,
    required this.emitOnlyOnChange,
  });

  void handleCommand(Cmd command) {
    final previousState = hub.currentState;
    final nextState = onCommand(ctx, previousState, command);
    final changed = !emitOnlyOnChange || nextState != previousState;
    if (!changed) {
      hub.currentState = nextState;
      return;
    }

    hub.notify(nextState);
  }
}

final class _StatefulSubscriptionHub<State> {
  final bool replayCurrent;
  final Set<_ObserverEntry<State>> _entries = {};
  State currentState;
  bool _isDisposed = false;

  _StatefulSubscriptionHub({
    required State initialState,
    required this.replayCurrent,
  }) : currentState = initialState;

  ActorSubscription attach(ActorObserver<State> observer, Scheduler scheduler) {
    if (_isDisposed) {
      observer.onComplete?.call();
      return ActorSubscription.disposed();
    }

    final entry = _ObserverEntry<State>(observer);
    _entries.add(entry);
    Timer? replayTimer;
    if (replayCurrent) {
      replayTimer = scheduler.schedule(Duration.zero, () {
        replayTimer = null;
        if (!_isDisposed && entry.active) {
          entry.observer.onData(currentState);
        }
      });
    }

    return ActorSubscription(() {
      replayTimer?.cancel();
      replayTimer = null;
      entry.active = false;
      _entries.remove(entry);
    });
  }

  void dispose() {
    if (_isDisposed) {
      return;
    }

    _isDisposed = true;
    final snapshot = _entries.toList(growable: false);
    _entries.clear();
    for (var i = 0; i < snapshot.length; i++) {
      final entry = snapshot[i];
      if (entry.active) {
        entry.active = false;
        entry.observer.onComplete?.call();
      }
    }
  }

  void notify(State nextState) {
    currentState = nextState;
    if (_entries.isEmpty || _isDisposed) {
      return;
    }

    final snapshot = _entries.toList(growable: false);
    for (var i = 0; i < snapshot.length; i++) {
      final entry = snapshot[i];
      if (entry.active) {
        entry.observer.onData(currentState);
      }
    }
  }
}

/// Convenience extension on [ActorContext] for spawning supervised child
/// stateful actors from inside a parent actor's [Behavior].
extension StatefulActorContextExtension<Msg> on ActorContext<Msg> {
  /// Spawns a supervised child actor managing an immutable [State] driven by
  /// incoming commands of type [Cmd] under a strict Unidirectional Data Flow
  /// (UDF) / Model-View-Intent (MVI) pattern.
  ///
  /// The spawned actor is lifecycle-bound as a child of the current [ActorContext]
  /// and automatically stops when its parent stops.
  ///
  /// - [name]: A unique name identifying the child actor within this context's
  ///   supervision scope.
  /// - [initialState]: The starting immutable state before any commands are
  ///   processed.
  /// - [onCommand]: A synchronous [StateTransition] function that computes the
  ///   next [State] from the current state and an incoming [Cmd].
  /// - [emitOnlyOnChange]: When `true` (default), observers are notified only if
  ///   the newly computed state is not equal (`!=`) to the previous state.
  /// - [replayCurrent]: When `true` (default), newly attached observers
  ///   immediately receive the current state snapshot upon subscription.
  /// - [idleTimeout]: An optional duration of inactivity after which the child
  ///   actor automatically stops itself.
  /// - [onStop]: An optional callback invoked when the child actor stops or
  ///   terminates.
  ///
  /// Returns an [ActorRef] capable of receiving commands of type [Cmd].
  ActorRef<Cmd> spawnStateful<Cmd, State>(
    String name, {
    required State initialState,
    required StateTransition<Cmd, State> onCommand,
    bool emitOnlyOnChange = true,
    bool replayCurrent = true,
    Duration? idleTimeout,
    void Function()? onStop,
  }) {
    return spawn<Cmd>(
      name,
      (ctx) {
        return createStatefulBehavior<Cmd, State>(
          ctx,
          initialState: initialState,
          onCommand: onCommand,
          emitOnlyOnChange: emitOnlyOnChange,
          replayCurrent: replayCurrent,
          onStop: onStop,
        );
      },
      idleTimeout: idleTimeout,
    );
  }
}

/// Client-side reactive extensions on any [ActorRef] created via
/// `spawnStateful`.
extension StatefulActorRefExtension<Cmd> on ActorRef<Cmd> {
  /// Subscribes to a derived slice of type [Selected] from this actor's
  /// [State], notifying [observer] only when the selected value changes (`!=`).
  ///
  /// Whenever the underlying actor emits a state update, [selector] extracts
  /// the slice of type [Selected]. If the newly selected value is equal (`==`)
  /// to the previously emitted slice, the update is suppressed so listeners
  /// and UI widgets rebuild only when their specific slice changes.
  ///
  /// - [system]: The [ActorSystem] managing this actor instance.
  /// - [selector]: A pure projection function that extracts a slice of type
  ///   [Selected] from the full [State].
  /// - [observer]: The [ActorObserver] that receives distinct slice updates,
  ///   errors, and completion signals.
  ///
  /// Returns an [ActorSubscription] that detaches [observer] when
  /// `unsubscribe()` is called.
  ActorSubscription selectState<State, Selected>(
    ActorSystem system, {
    required Selected Function(State state) selector,
    required ActorObserver<Selected> observer,
  }) {
    var hasPrevious = false;
    late Selected previousValue;
    return subscribeState<State>(
      system,
      ActorObserver<State>(
        onData: (state) {
          final nextValue = selector(state);
          if (!hasPrevious || nextValue != previousValue) {
            hasPrevious = true;
            previousValue = nextValue;
            observer.onData(nextValue);
          }
        },
        onError: observer.onError,
        onComplete: observer.onComplete,
      ),
    );
  }

  /// Subscribes directly to full state snapshots of type [State] emitted by
  /// this reactive actor without allocating an intermediate Dart `Stream`.
  ///
  /// Whether the initial snapshot is replayed immediately upon subscription and
  /// whether duplicate consecutive states (`==`) are suppressed depends on the
  /// `replayCurrent` and `emitOnlyOnChange` flags configured when the actor
  /// was spawned.
  ///
  /// - [system]: The [ActorSystem] managing this actor instance.
  /// - [observer]: The [ActorObserver] that receives pushed [State] updates,
  ///   errors, and completion signals.
  ///
  /// Returns an [ActorSubscription] that detaches [observer] when
  /// `unsubscribe()` is called.
  ActorSubscription subscribeState<State>(
    ActorSystem system,
    ActorObserver<State> observer,
  ) {
    if (!system.isAlive(this)) {
      observer.onComplete?.call();
      return ActorSubscription.disposed();
    }

    final hub = _hubs[this];
    if (hub is! _StatefulSubscriptionHub<State>) {
      throw StateError(
        'Actor $this was not created with spawnStateful<$Cmd, $State>.',
      );
    }

    return hub.attach(observer, system.scheduler);
  }

  /// Exposes a derived slice of type [Selected] from this actor's [State] as a
  /// lazy, single-subscription Dart [Stream].
  ///
  /// The underlying subscription is deferred until a listener attaches to the
  /// returned [Stream]. Whenever the actor updates its state, [selector]
  /// extracts the slice of type [Selected] and emits it only when the value
  /// changes (`!=`). Canceling the stream subscription automatically detaches
  /// the underlying observer.
  ///
  /// - [system]: The [ActorSystem] managing this actor instance.
  /// - [selector]: A pure projection function that extracts a slice of type
  ///   [Selected] from the full [State].
  ///
  /// Returns a lazy [Stream] emitting distinct values of type [Selected].
  Stream<Selected> toSelectedStream<State, Selected>(
    ActorSystem system, {
    required Selected Function(State state) selector,
  }) {
    return toActorStream<Selected>(
      (observer) {
        return selectState<State, Selected>(
          system,
          selector: selector,
          observer: observer,
        );
      },
    );
  }

  /// Exposes this actor's full state snapshots of type [State] as a lazy,
  /// single-subscription Dart [Stream].
  ///
  /// The underlying subscription is deferred until a listener attaches to the
  /// returned [Stream], bridging push notifications from [subscribeState] into
  /// standard stream events. Whether an initial snapshot is replayed on listen
  /// and whether duplicate consecutive states (`==`) are suppressed depends on
  /// the `replayCurrent` and `emitOnlyOnChange` flags configured when the actor
  /// was spawned. Canceling the stream subscription automatically detaches the
  /// underlying observer.
  ///
  /// - [system]: The [ActorSystem] managing this actor instance.
  ///
  /// Returns a lazy [Stream] emitting snapshots of type [State].
  Stream<State> toStateStream<State>(ActorSystem system) {
    return toActorStream<State>(
      (observer) {
        return subscribeState<State>(system, observer);
      },
    );
  }
}

/// Convenience extensions for spawning root stateful actors on [ActorSystem].
extension StatefulActorSystemExtension on ActorSystem {
  /// Spawns a root actor managing an immutable [State] driven by incoming
  /// commands of type [Cmd] under a strict Unidirectional Data Flow (UDF) /
  /// Model-View-Intent (MVI) pattern.
  ///
  /// The spawned actor is supervised at the root level of this [ActorSystem]
  /// and processes commands synchronously without coupling its core loop to
  /// Dart `Stream`s.
  ///
  /// - [name]: A unique name identifying the root actor within this
  ///   [ActorSystem].
  /// - [initialState]: The starting immutable state before any commands are
  ///   processed.
  /// - [onCommand]: A synchronous [StateTransition] function that computes the
  ///   next [State] from the current state and an incoming [Cmd].
  /// - [emitOnlyOnChange]: When `true` (default), observers are notified only if
  ///   the newly computed state is not equal (`!=`) to the previous state.
  /// - [replayCurrent]: When `true` (default), newly attached observers
  ///   immediately receive the current state snapshot upon subscription.
  /// - [idleTimeout]: An optional duration of inactivity after which the actor
  ///   automatically stops itself.
  /// - [onStop]: An optional callback invoked when the actor stops or
  ///   terminates.
  ///
  /// Returns an [ActorRef] capable of receiving commands of type [Cmd].
  ActorRef<Cmd> spawnStateful<Cmd, State>(
    String name, {
    required State initialState,
    required StateTransition<Cmd, State> onCommand,
    bool emitOnlyOnChange = true,
    bool replayCurrent = true,
    Duration? idleTimeout,
    void Function()? onStop,
  }) {
    return spawn<Cmd>(
      name,
      (ctx) {
        return createStatefulBehavior<Cmd, State>(
          ctx,
          initialState: initialState,
          onCommand: onCommand,
          emitOnlyOnChange: emitOnlyOnChange,
          replayCurrent: replayCurrent,
          onStop: onStop,
        );
      },
      idleTimeout: idleTimeout,
    );
  }
}
