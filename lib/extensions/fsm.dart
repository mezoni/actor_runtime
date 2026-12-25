import '../actors.dart';
import 'fsm_behavior_logic.dart';
import 'observable.dart';

/// Factory callback creating an [FsmBehaviorLogic] instance bound to the
/// spawned actor's [context].
typedef FsmBehaviorFactory<Msg, Data, State>
    = FsmBehaviorLogic<Msg, Data, State> Function(ActorContext<Msg> context);

/// Public facade exposing an [FsmBehaviorLogic]-backed actor to external
/// callers.
///
/// Bridges message-driven actor execution ([actor], [send], [stop]) with
/// reactive state observation via [Observable] (`state`) and direct read
/// access to state-associated [data]. Obtain an instance using [Fsm.spawn],
/// `ActorSystem.spawnFsm`, or `ActorContext.spawnFsm`.
final class Fsm<Msg, Data, State> {
  final ActorSystem _system;

  final ActorRef<Msg> _actor;

  final FsmBehaviorLogic<Msg, Data, State> _logic;

  Fsm._(this._system, this._actor, this._logic);

  /// The underlying [ActorRef] for inter-actor messaging, `ask` / `askAsync`
  /// requests, or `DeathWatch` registration.
  ActorRef<Msg> get actor {
    return _actor;
  }

  /// The state-associated mutable or immutable [Data] model managed by the
  /// underlying [FsmBehaviorLogic] instance.
  Data get data {
    return _logic.data;
  }

  /// Read-only reactive [Observable] tracking the current [State] of the
  /// machine and notifying subscribers on state transitions.
  ///
  /// Automatically disposed when the backing actor terminates.
  Observable<State> get state {
    return _logic.state;
  }

  /// Enqueues [message] into the underlying actor's mailbox for asynchronous
  /// processing by the state machine.
  void send(Msg message) {
    _system.send(_actor, message);
  }

  /// Stops the underlying FSM actor and disposes its reactive [state]
  /// observable.
  ///
  /// Idempotent: subsequent calls after the actor has terminated have no
  /// effect.
  void stop() {
    _system.stop(_actor);
  }

  /// Spawns a root-level FSM actor named [name] in [system] using [factory]
  /// and wraps it in a public [Fsm] facade.
  ///
  /// Optionally configures an [idleTimeout] after which the actor terminates
  /// automatically if no messages arrive.
  static Fsm<Msg, Data, State> spawn<Msg, Data, State>(
    ActorSystem system,
    String name,
    FsmBehaviorFactory<Msg, Data, State> factory, {
    Duration? idleTimeout,
  }) {
    late final FsmBehaviorLogic<Msg, Data, State> logic;
    final actor = system.spawn<Msg>(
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
