# Changelog

## 0.1.3 (2026-12-24)

### Added

- **Unified Request-Reply Contract (RequestMessage&NoReplyRequest):** Promoted the request-reply routing contract to the core library via `RequestMessage`(with `replyTo` and `withReplyTo`) and the `NoReplyRequest` convenience mixin for fire-and-forget commands, unifying request-reply (ask, request) messaging for heterogeneous computing, independent of physical actor location (local, isolate, and remote execution boundaries).
- **Dedicated Ask & Request Test Suite (`test/ask_test.dart`):** Added comprehensive unit tests covering successful replies, timeouts, target termination, builder exceptions, invalid reply types, concurrent asks, and parent-child lifecycle cleanup.
- **Isolate Worker vs `compute()` Example (`example/isolate_worker_vs_compute.dart`):** Added a side-by-side demonstration comparing unstoppable `Isolate.run()` / `compute()` execution against `IsolateWorker` with hard mid-work cancellation via `AbortController` / `AbortSignal` and `worker.stop()`.

### Changed

- **Enforced `RequestMessage<Msg>` Across Ask APIs:** Constrained `askInternal`, `ActorSystemExtension.ask`, `ActorSystemExtension.askAsync`, `ActorSystemExtension.request`, and `ActorContext.ask` to require `Msg extends RequestMessage<Msg>`, adding runtime response type validation (`msg is Res`) with descriptive `StateError` reporting.
- **Migrated Isolate Bridge to `RequestMessage<Msg>`:** Replaced the isolate-specific `IsolateMessage<Msg>` interface with the unified `RequestMessage<Msg>` contract across `spawnInIsolate`, `spawnIsolateWorker`, and examples.

## 0.1.2 (2026-12-24)

### Added

- **Isolate Message Contract (`IsolateMessage<Msg>`):** Added the `IsolateMessage<Msg>` interface and `ActorRef.castTo()` method to standardize `replyTo` extraction and bridge rebinding across isolate boundaries with full compile-time type safety.
- **Polymorphic Isolate Actor Example:** Added a new example demonstrating stateful isolate actors with polymorphic request protocols (`IsolateMessage<Msg>`), `request`, and `askAsync`.

### Changed

- **Simplified `spawnInIsolate` API:** Removed manual `extractReplyTo` and `replaceReplyTo` callbacks and the redundant `ReplyMsg` type parameter from `IsolateActorExtension.spawnInIsolate`; message protocols now implement `IsolateMessage<Msg>` directly for automatic bridge routing.
- **Isolate Worker & Examples:** Updated `spawnIsolateWorker` internals and existing isolate examples to use `IsolateMessage<Msg>` and `replyTo.castTo()`.

### Fixed

- **Strict FIFO Message Ordering in `spawnInIsolate`:** Unified message dispatching into a single scheduled drain loop (`enqueue` -> `scheduler.schedule(Duration.zero, flush)` -> `flush`) so messages buffered during isolate startup never race with or overtake subsequent messages.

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
