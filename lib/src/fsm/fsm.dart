import '../../actors.dart';
import '../../extensions/observable.dart';
import 'fsm_behavior_logic.dart';

/// Factory function creating an [FsmBehaviorLogic] instance for a spawned actor.
typedef FsmBehaviorFactory<Msg, Data, State>
    = FsmBehaviorLogic<Msg, Data, State> Function(ActorContext<Msg> context);

/// Public facade exposing an [FsmBehaviorLogic]-backed actor to external code.
///
/// Combines actor message dispatching ([send], [actor]) with reactive [state]
/// observation via [Observable] and direct access to state-associated [data].
final class Fsm<Msg, Data, State> {
  final ActorSystem _system;

  final ActorRef<Msg> _actor;

  final FsmBehaviorLogic<Msg, Data, State> _logic;

  Fsm._(this._system, this._actor, this._logic);

  /// Spawns a root-level FSM actor named [name] in [system] using [factory]
  /// and wraps it in a public [Fsm] facade.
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

  /// The underlying [ActorRef] for inter-actor messaging or `watch` registration.
  ActorRef<Msg> get actor {
    return _actor;
  }

  /// The state-associated data object exposed by the machine.
  Data get data {
    return _logic.data;
  }

  /// Read-only reactive observable tracking the current [State] of the machine.
  Observable<State> get state {
    return _logic.state;
  }

  /// Delivers [message] to the underlying actor's mailbox.
  void send(Msg message) {
    _system.send(_actor, message);
  }

  /// Stops the underlying actor.
  void stop() {
    _system.stop(_actor);
  }
}
