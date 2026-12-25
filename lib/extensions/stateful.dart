import 'dart:async';

import '../actors.dart';

/// Creates a Bloc / StateNotifier-style [Behavior] managing a reactive [State]
/// driven by incoming commands of type [Cmd].
///
/// Initializes the actor with [initialState] and processes each incoming [Cmd]
/// sequentially through [onCommand], passing a typed `ActorContext<Cmd>` so
/// transitions can schedule follow-up commands or interact with child actors.
///
/// External subscribers attach via [ActorObserver] and receive pushed updates
/// without coupling the actor's mailbox to Dart [Stream]s:
/// - When [emitOnlyOnChange] is `true` (the default), observers are notified
///   only when the state returned by [onCommand] is not equal (`!=`) to the
///   previous state.
/// - When [replayCurrent] is `true` (the default), newly attached observers
///   immediately receive the current [State] upon subscription.
/// - When the actor stops, all active observers receive an `onComplete`
///   notification, and [onStop] (if provided) is invoked for cleanup.
Behavior<Object?> createStatefulBehavior<Cmd, State>(
  ActorContext<Object?> ctx, {
  required State initialState,
  required StateTransition<Cmd, State> onCommand,
  bool emitOnlyOnChange = true,
  bool replayCurrent = true,
  void Function()? onStop,
}) {
  final machine = _StatefulMachine<Cmd, State>(
    ActorContext<Cmd>(ActorRef<Cmd>.castFrom(ctx.self), ctx.system),
    initialState: initialState,
    onCommand: onCommand,
    emitOnlyOnChange: emitOnlyOnChange,
    replayCurrent: replayCurrent,
  );

  return Behavior<Object?>(
    (rawMsg) {
      if (rawMsg is _SubscribeState<State>) {
        machine.subscribe(rawMsg.entry);
        return Behavior.same();
      }

      if (rawMsg is _UnsubscribeState<State>) {
        machine.unsubscribe(rawMsg.entry);
        return Behavior.same();
      }

      machine.handleCommand(rawMsg as Cmd);
      return Behavior.same();
    },
    onStop: () {
      try {
        onStop?.call();
      } finally {
        machine.dispose();
      }
    },
  );
}

/// Converts any [ActorObserver]-based subscription into a lazy, single-subscription
/// Dart [Stream<S>].
///
/// The provided [subscribe] callback is not invoked until a listener attaches
/// to the returned stream (`onListen`), avoiding unnecessary actor traffic
/// while the stream has no subscribers:
/// - `onData` events from the [ActorObserver] are forwarded to the stream.
/// - `onError` events are forwarded as stream errors.
/// - `onComplete` closes the stream controller cleanly.
///
/// Canceling the stream subscription automatically calls
/// [ActorSubscription.unsubscribe] to detach the underlying actor observer.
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

/// Function signature transforming the current [state] and an incoming
/// [command] into the next [State].
///
/// Receives a typed [ActorContext<Cmd>] (`ctx`), allowing the transition
/// handler to spawn children, schedule timers, or dispatch side-effect
/// messages while computing the new state.
typedef StateTransition<Cmd, State> = State Function(
  ActorContext<Cmd> ctx,
  State state,
  Cmd command,
);

/// Observer contract for receiving pushed values, errors, and completion
/// signals from a reactive actor without coupling the actor to Dart [Stream]s.
final class ActorObserver<D> {
  /// Invoked whenever the observed actor emits a new state or data value [D].
  final void Function(D data) onData;

  /// Optional callback invoked when the observed actor encounters or reports
  /// an error.
  final void Function(Object error, [StackTrace? stackTrace])? onError;

  /// Optional callback invoked once when the observed actor stops and will
  /// emit no further values.
  final void Function()? onComplete;

  /// Creates an [ActorObserver] with a required [onData] handler and optional
  /// [onError] and [onComplete] callbacks.
  ActorObserver({
    required this.onData,
    this.onError,
    this.onComplete,
  });
}

/// Handle returned when subscribing to a reactive actor, allowing the caller
/// to detach its [ActorObserver] cleanly.
final class ActorSubscription {
  bool _isDisposed = false;

  final void Function() _unsubscribe;

  /// Creates an active [ActorSubscription] backed by the given [_unsubscribe]
  /// callback.
  ActorSubscription(this._unsubscribe);

  /// Creates an already-disposed subscription, typically returned when
  /// attempting to subscribe to an already stopped actor.
  ActorSubscription.disposed()
      : _isDisposed = true,
        _unsubscribe = _voidCallback;

  /// Whether [unsubscribe] has already been called on this handle.
  bool get isDisposed {
    return _isDisposed;
  }

  /// Detaches the associated observer from the reactive actor.
  ///
  /// Idempotent: subsequent calls after the first have no effect.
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
  final StateTransition<Cmd, State> onCommand;
  final bool emitOnlyOnChange;
  final bool replayCurrent;
  State _currentState;
  final Set<_ObserverEntry<State>> _entries = {};

  _StatefulMachine(
    this.ctx, {
    required State initialState,
    required this.onCommand,
    required this.emitOnlyOnChange,
    required this.replayCurrent,
  }) : _currentState = initialState;

  void dispose() {
    for (final entry in _entries.toList(growable: false)) {
      if (entry.active) {
        entry.active = false;
        entry.observer.onComplete?.call();
      }
    }
    _entries.clear();
  }

  void handleCommand(Cmd command) {
    final nextState = onCommand(ctx, _currentState, command);
    final changed = !emitOnlyOnChange || nextState != _currentState;
    _currentState = nextState;

    if (!changed || _entries.isEmpty) {
      return;
    }

    for (final entry in _entries.toList(growable: false)) {
      if (entry.active) {
        entry.observer.onData(_currentState);
      }
    }
  }

  void subscribe(_ObserverEntry<State> entry) {
    if (!entry.active) {
      return;
    }

    _entries.add(entry);
    if (replayCurrent && entry.active) {
      entry.observer.onData(_currentState);
    }
  }

  void unsubscribe(_ObserverEntry<State> entry) {
    entry.active = false;
    _entries.remove(entry);
  }
}

final class _SubscribeState<State> {
  final _ObserverEntry<State> entry;

  _SubscribeState(this.entry);
}

final class _UnsubscribeState<State> {
  final _ObserverEntry<State> entry;

  _UnsubscribeState(this.entry);
}

/// Convenience extension on [ActorContext] for spawning supervised child
/// stateful actors from inside a parent actor's [Behavior].
extension StatefulActorContextExtension<ParentMsg> on ActorContext<ParentMsg> {
  /// Spawns a child stateful actor named [name] owned by this actor (`self`).
  ///
  /// The child is initialized with [initialState] and processes incoming
  /// commands of type [Cmd] sequentially through [onCommand]. Because it is
  /// spawned via this context, its lifecycle is bound to the parent actor and
  /// governed by the parent's supervision strategy.
  ///
  /// - [emitOnlyOnChange]: when `true` (the default), attached observers are
  ///   notified only when the next state differs (`!=`) from the current state.
  /// - [replayCurrent]: when `true` (the default), newly subscribed observers
  ///   immediately receive the latest state upon subscription.
  /// - [idleTimeout]: optional inactivity duration after which the child actor
  ///   automatically stops if no messages arrive.
  /// - [onStop]: optional cleanup callback invoked when the child stops.
  ///
  /// Returns a typed [ActorRef<Cmd>] for sending commands or subscribing to
  /// state updates.
  ActorRef<Cmd> spawnStateful<Cmd, State>(
    String name, {
    required State initialState,
    required StateTransition<Cmd, State> onCommand,
    bool emitOnlyOnChange = true,
    bool replayCurrent = true,
    Duration? idleTimeout,
    void Function()? onStop,
  }) {
    final ref = spawn<Object?>(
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

    return ActorRef<Cmd>.castFrom(ref);
  }
}

/// Client-side reactive extensions on any [ActorRef<Cmd>] created via
/// `spawnStateful`.
extension StatefulActorRefExtension<Cmd> on ActorRef<Cmd> {
  /// Subscribes to a derived slice [Selected] of [State], notifying [observer]
  /// only when the selected value actually changes
  /// (`nextSelected != previousSelected`).
  ///
  /// Uses [selector] to project each incoming [State] emitted by this actor on
  /// [system] into a [Selected] value, suppressing duplicate notifications when
  /// unrelated fields of [State] change.
  ///
  /// Forwards `onError` and `onComplete` signals directly to [observer]. If
  /// this actor is already stopped on [system], invokes
  /// `observer.onComplete` immediately and returns
  /// [ActorSubscription.disposed].
  ///
  /// Returns an [ActorSubscription] handle that detaches the underlying
  /// subscription when disposed.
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

  /// Subscribes an [ActorObserver<State>] to full state updates emitted by this
  /// actor on [system].
  ///
  /// If the actor was created with `replayCurrent: true`, [observer] receives
  /// the current [State] asynchronously once the subscription message is
  /// processed by the actor's mailbox.
  ///
  /// If this actor is already stopped on [system], invokes
  /// `observer.onComplete` immediately and returns
  /// [ActorSubscription.disposed].
  ///
  /// Returns an [ActorSubscription] handle that detaches [observer] when
  /// disposed.
  ActorSubscription subscribeState<State>(
    ActorSystem system,
    ActorObserver<State> observer,
  ) {
    if (!system.activeActors.contains(this)) {
      observer.onComplete?.call();
      return ActorSubscription.disposed();
    }

    final entry = _ObserverEntry<State>(observer);
    system.send(
      ActorRef<Object?>.castFrom(this),
      _SubscribeState<State>(entry),
    );

    return ActorSubscription(() {
      entry.active = false;
      if (system.activeActors.contains(this)) {
        system.send(
          ActorRef<Object?>.castFrom(this),
          _UnsubscribeState<State>(entry),
        );
      }
    });
  }

  /// Exposes a derived slice [Selected] of [State] as a lazy, deduplicated
  /// Dart [Stream<Selected>].
  ///
  /// Subscribes to this actor on [system] only when the returned stream is
  /// listened to, projects each state with [selector], and emits only when the
  /// selected value changes (`nextSelected != previousSelected`).
  ///
  /// Canceling the stream subscription automatically disposes the underlying
  /// [ActorSubscription]; when the actor stops, the stream closes cleanly.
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

  /// Exposes full state updates from this actor on [system] as a lazy Dart
  /// [Stream<State>].
  ///
  /// Subscribes to this actor only when the returned stream receives a
  /// listener, forwarding emitted states, errors, and completion signals.
  ///
  /// Canceling the stream subscription automatically disposes the underlying
  /// [ActorSubscription]; when the actor stops, the stream closes cleanly.
  Stream<State> toStateStream<State>(ActorSystem system) {
    return toActorStream<State>(
      (observer) => subscribeState<State>(system, observer),
    );
  }
}

/// Convenience extensions for spawning root stateful actors on [ActorSystem].
extension StatefulActorSystemExtension on ActorSystem {
  /// Spawns a root stateful actor named [name] exposing a typed [ActorRef<Cmd>].
  ///
  /// Initializes the actor with [initialState] and processes incoming
  /// commands of type [Cmd] sequentially through [onCommand]. Because it is
  /// spawned directly on this [ActorSystem], it runs as a top-level actor
  /// governed by the system's root supervision strategy.
  ///
  /// - [emitOnlyOnChange]: when `true` (the default), attached observers are
  ///   notified only when the next state differs (`!=`) from the current state.
  /// - [replayCurrent]: when `true` (the default), newly subscribed observers
  ///   immediately receive the latest state upon subscription.
  /// - [idleTimeout]: optional inactivity duration after which the actor
  ///   automatically stops if no messages arrive.
  /// - [onStop]: optional cleanup callback invoked when the actor stops.
  ///
  /// Returns a typed [ActorRef<Cmd>] for sending commands or subscribing to
  /// state updates.
  ActorRef<Cmd> spawnStateful<Cmd, State>(
    String name, {
    required State initialState,
    required StateTransition<Cmd, State> onCommand,
    bool emitOnlyOnChange = true,
    bool replayCurrent = true,
    Duration? idleTimeout,
    void Function()? onStop,
  }) {
    final ref = spawn<Object?>(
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

    return ActorRef<Cmd>.castFrom(ref);
  }
}
