import '../actors.dart';
import 'fsm_behavior_logic.dart';
import 'observable.dart';

/// Factory callback creating an [FsmBehaviorLogic] instance bound to the
/// spawned actor's [context].
typedef FsmBehaviorFactory<Event, Data, State>
    = FsmBehaviorLogic<Event, Data, State> Function(
        ActorContext<Event> context);

/// Client facade for interacting with a running finite state machine (FSM).
///
/// Provides a high-level interface to the state machine without exposing its
/// internal logic:
/// - **Input events:** Dispatch events to the machine via [send].
/// - **Lifecycle control:** Shut down the machine cleanly via [stop].
/// - **Reactive state observation:** Subscribe to state changes from outside
///   through [state] ([Observable]).
/// - **Data inspection:** Read the current contextual [data] model.
///
/// Under the hood, the state machine is backed by an actor ([actor]), so
/// shutting down the host [ActorSystem] automatically stops the machine and
/// cleans up its resources.
///
/// Obtain an instance via `Fsm.spawn` or the `spawnFsm` extensions on
/// `ActorSystem` and `ActorContext`.
final class Fsm<Event, Data, State> {
  final ActorSystem _system;

  final ActorRef<Event> _actor;

  final FsmBehaviorLogic<Event, Data, State> _logic;

  Fsm._(this._system, this._actor, this._logic);

  /// The backing [ActorRef] for inter-actor messaging, `ask` / `askAsync`
  /// requests, or `DeathWatch` registration.
  ActorRef<Event> get actor {
    return _actor;
  }

  /// The current contextual [Data] instance managed by the state machine.
  Data get data {
    return _logic.data;
  }

  /// Read-only reactive [Observable] tracking the current [State] of the
  /// machine and notifying external subscribers when the state changes.
  ///
  /// Automatically disposed when the state machine stops.
  Observable<State> get state {
    return _logic.state;
  }

  /// Sends an [event] to the state machine for asynchronous processing.
  void send(Event event) {
    _system.send(_actor, event);
  }

  /// Stops the state machine, aborting any active state-scoped tasks and
  /// disposing [state].
  ///
  /// Idempotent: subsequent calls after the machine has stopped have no
  /// effect.
  void stop() {
    _system.stop(_actor);
  }

  /// Starts a state machine named [name] in [system] using [factory] and
  /// returns an [Fsm] facade bound to it.
  ///
  /// - [system]: The [ActorSystem] hosting the state machine.
  /// - [name]: A unique name identifying the state machine within [system].
  /// - [factory]: An [FsmBehaviorFactory] creating the [FsmBehaviorLogic]
  ///   instance that drives the machine.
  /// - [idleTimeout]: An optional duration of inactivity after which the state
  ///   machine automatically stops itself.
  static Fsm<Event, Data, State> spawn<Event, Data, State>(
    ActorSystem system,
    String name,
    FsmBehaviorFactory<Event, Data, State> factory, {
    Duration? idleTimeout,
  }) {
    late final FsmBehaviorLogic<Event, Data, State> logic;
    final actor = system.spawn<Event>(
      name,
      (ctx) {
        logic = factory(ctx);
        return logic.toBehavior();
      },
      idleTimeout: idleTimeout,
    );

    return Fsm._(system, actor, logic);
  }
}
