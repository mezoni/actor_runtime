import 'dart:async';

import '../actors.dart';

final Expando<_StatefulSubscriptionHub<dynamic>> _hubs =
    Expando<_StatefulSubscriptionHub<dynamic>>('_statefulHubs');

/// Creates a Bloc / StateNotifier-style [Behavior] managing a reactive [State]
/// driven by incoming commands of type [Cmd].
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

/// Converts any [ActorObserver]-based subscription into a lazy, single-subscription
/// Dart [Stream<S>].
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
typedef StateTransition<Cmd, State> = State Function(
  ActorContext<Cmd> ctx,
  State state,
  Cmd command,
);

/// Observer contract for receiving pushed values, errors, and completion
/// signals from a reactive actor without coupling the actor to Dart [Stream]s.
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

/// Client-side reactive extensions on any [ActorRef<Cmd>] created via
/// `spawnStateful`.
extension StatefulActorRefExtension<Cmd> on ActorRef<Cmd> {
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
