# Changelog

## 0.1.0

* Initial release of the typed Actor Model library.
* Core `ActorSystem` runtime with `Behavior` state transitions (`become`), `ActorRef` addressing, `ActorContext`, `DeathWatch` (`watch` / `ActorTerminated`), self-scheduled timers, `request` callbacks, and `pipeTo`.
* Causal `<T, M, A, P>` event tracking (`ActorEvent`) based on Clinger's Actor Event Diagram.
* Included extensions:
  * `abort_controller` (`AbortController` / `AbortSignal`)
  * `causal_tracer` & `causal_formatters` (ASCII trees & Mermaid.js flowcharts)
  * `fsm` & `observable` (declarative `FsmBehaviorLogic` and reactive `Fsm` facade)
  * `isolate_actor` & `isolate_worker` (offloading stateful actors and stateless workers to physical isolates)
  * `test_kit` (deterministic scheduler control for unit tests)
