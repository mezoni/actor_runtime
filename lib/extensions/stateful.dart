import 'dart:async';

import '../actors.dart';

/// Creates a Bloc / StateNotifier-style [Behavior] managing a reactive [State]
/// driven by incoming commands of type [Cmd].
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

/// Converts any [ActorObserver]-based subscription into a lazy Dart [Stream].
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

/// Function signature transforming current [state] and incoming [command]
/// into the next [State].
typedef StateTransition<Cmd, State> = State Function(
  ActorContext<Cmd> ctx,
  State state,
  Cmd command,
);

/// Observer contract for receiving pushed values, errors, and completion signals
/// from a reactive actor without coupling the actor to Dart `Stream`s.
final class ActorObserver<D> {
  final void Function(D data) onData;

  final void Function(Object error, [StackTrace? stackTrace])? onError;

  final void Function()? onComplete;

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

  ActorSubscription(this._unsubscribe);

  /// Creates an already-disposed subscription (used when subscribing to a
  /// terminated actor).
  ActorSubscription.disposed()
      : _isDisposed = true,
        _unsubscribe = _voidCallback;

  bool get isDisposed {
    return _isDisposed;
  }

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

extension StatefulActorContextExtension<ParentMsg> on ActorContext<ParentMsg> {
  /// Spawns a child stateful actor owned by this actor (`self`).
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
  /// only when the selected value actually changes (`nextSelected != previousSelected`).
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

  /// Subscribes an [ActorObserver<State>] to full state updates from this actor.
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

  /// Exposes full state updates from this actor as a lazy Dart [Stream<State>].
  Stream<State> toStateStream<State>(ActorSystem system) {
    return toActorStream<State>(
      (observer) => subscribeState<State>(system, observer),
    );
  }
}

/// Ergonomic extensions for spawning stateful actors on [ActorSystem].
extension StatefulActorSystemExtension on ActorSystem {
  /// Spawns a root stateful actor exposing a typed [ActorRef<Cmd>].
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
