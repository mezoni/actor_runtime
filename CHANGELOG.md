# Changelog

## 0.1.1 (2026-12-23)

### Added

- **FSM Invocation Timeouts:** Added `timeout` and `onTimeout` parameters to `FsmBehaviorLogic.invoke()`, allowing individual asynchronous invocations to abort and trigger custom timeout handling independently without affecting parallel invocations.
- **Actor Context Scheduler:** Exposed `scheduler` directly on `ActorContext` (delegating to `ActorSystem.scheduler`) for deterministic scheduling in production and virtual time testing via `TestKit`.
- **Argument Validation:** Added validation in `FsmBehaviorLogic.invoke()` throwing an `ArgumentError` when `timeout` is specified without `onTimeout` or when `timeout <= Duration.zero`.

### Changed

- **AbortSignal Listener Signature:** Updated `AbortSignal.listen` callback from `void Function()` to `void Function(Exception exception)` so listeners receive the cancellation exception directly without needing to call `throwIfAborted()`.
- **Examples:** Updated `example/session_fsm.dart` and `example/session_reactive_fsm.dart` to demonstrate `invoke()` timeouts, automatic timer cleanup on state exit, and the updated `AbortSignal.listen` signature.

### Fixed

- **Per-Invocation Cancellation:** Isolated `AbortController` and `Timer` lifecycles per `invoke()` call so timing out one invocation no longer aborts sibling invocations in the same state.
- **Synchronous Invocation Error Handling:** Wrapped invocation execution in `Future.sync()` inside `FsmBehaviorLogic.invoke()` to ensure synchronous throws cancel active timeout timers and trigger `onError`.

## 0.1.0

- Initial release of the typed Actor Model library.
- Core `ActorSystem` runtime with `Behavior` state transitions (`become`), `ActorRef` addressing, `ActorContext`, `DeathWatch` (`watch` / `ActorTerminated`), self-scheduled timers, `request` callbacks, and `pipeTo`.
- Causal `<T, M, A, P>` event tracking (`ActorEvent`) based on Clinger's Actor Event Diagram.
- Included extensions:
  - `abort_controller` (`AbortController` / `AbortSignal`)
  - `causal_tracer` & `causal_formatters` (ASCII trees & Mermaid.js flowcharts)
  - `fsm` & `observable` (declarative `FsmBehaviorLogic` and reactive `Fsm` facade)
  - `isolate_actor` & `isolate_worker` (offloading stateful actors and stateless workers to physical isolates)
  - `test_kit` (deterministic scheduler control for unit tests)
