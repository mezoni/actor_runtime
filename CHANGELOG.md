### Changed

## 0.1.10

### Added

- **Pluggable Frame Codecs (`ActorNode`, `RemoteTransport`, & `RemoteSession`):** Added support for pluggable `Codec<Object?, Object?>` encoders and decoders in `ActorNode`, enabling binary (`List<int>`) frame delivery alongside text (`String`) frames across `RemoteTransport` implementations.
- **`TypeRegistry` & `TypedSerializer` (`lib/extensions/type_registry.dart`):** Added `TypeRegistry` and `TypedSerializer` for polymorphic conversion between typed Dart objects and JSON-compatible maps (`Map<String, Object?>`).
- **Fan-Out / Fan-In Scale & Memory Benchmark:** Added `example/fanout_benchmark.dart` measuring concurrent actor spawn/stop throughput, per-actor RSS memory footprint, and high-concurrency scatter-gather latency (`send` vs `ActorContext.ask`) across up to 50,000 live actors.
- **Stream Bridging (`pipeStreamTo` & `pipeStreamToSelf`):** Added `ActorSystem.pipeStreamTo` and `ActorContextExtension.pipeStreamToSelf` to forward external `Stream` events into an actor's mailbox while preserving causal `activatorId` metadata and automatically cancelling the underlying `StreamSubscription` if the target actor terminates early.

### Changed

- **Decoupled Remoting & Persistence from `String`-Only JSON:** Replaced `JsonCodecRegistry` and `TypeSerializer` with `TypeRegistry` and `TypedSerializer` across `ActorNode` and event journals, removing hardcoded `jsonEncode`/`jsonDecode` calls from transport framing in favor of the configured `Codec<Object?, Object?>`.
- **Batched Zero-Delay Scheduling in `DefaultScheduler`:** Replaced per-message `Timer(Duration.zero, ...)` allocations in `DefaultScheduler` with a bounded FIFO drain queue (`_maxBatchPerTurn = 128`), eliminating Dart VM timer-port transition overhead while preserving strict `Timer` semantics, fairness for I/O and delayed timers, and isolate idle sleep.
- **Zero-Allocation Fast Path When Causal Tracing Is Idle:** Gated `<T, M, A, P>` `ActorEvent` allocation and causal metadata tracking in `EventDispatcherService` behind the presence of an `onEvent` observer, removing per-message tracing overhead on the hot delivery path when observability hooks are not attached.

## 0.1.9

### Added

- **Extension API Documentation (`lib/extensions/`):** Documented public APIs across persistence (`persistence.dart`, `event_upcasting.dart`, `json_file_journal.dart`), fault tolerance (`circuit_breaker.dart`, `supervision.dart`, `saga.dart`), routing (`routers.dart`), remoting (`remote.dart`, `remote_transport.dart`, `in_memory_transport.dart`, `websocket_transport.dart`, `json_codec_registry.dart`), and causal tracing (`causal_tracer.dart`, `causal_formatters.dart`).
- **Event Upcasting Unit Test Suite (`test/extensions/event_upcasting_test.dart`):** Added unit tests covering `TypedEventUpcaster` (`single`, `drop`, `1-to-N` event splitting, and guard predicates), multi-hop `EventUpcasterChain` pipelines, non-mutating `UpcastingEventJournal` replay, and end-to-end `spawnEventSourced` actor recovery from legacy event schemas.
- **Event Upcasting Unit Test Suite (`test/extensions/event_upcasting_test.dart`):** Added unit tests covering `TypedEventUpcaster` (`single`, `drop`, `1-to-N` event splitting, and guard predicates), multi-hop `EventUpcasterChain` pipelines, non-mutating `UpcastingEventJournal` replay, and end-to-end `spawnEventSourced` actor recovery from legacy event schemas.
- **Transport `Envelope` & `Ask` Contract**: Introduced immutable `Ask` request markers and runtime-managed `Envelope` delivery metadata via `ActorContext.envelope` (`envelope.reply(...)` and `envelope.replyError(...)`).
- **Single-Reply Guard**: Added validation in `Envelope` so calling `reply()` or `replyError()` more than once on the same envelope throws a `StateError`.
- **Strict `Ask` Dispatch Check**: Added guards in `send()`, `sendAll()`, and `scheduleSelf()` that immediately throw an `ArgumentError` if an `Ask` message is dispatched without `ask()`.

## Changed

- **Envelope-Free Isolate Proxy Routing (`lib/extensions/isolate_actor.dart`, `Letter`):** Removed `IMessageEnvelope` constraints and in-place `replyTo` rebinding from `spawnInIsolate<Msg>` and `_IsolateProxySession`; the isolate proxy now extracts `sender` and `correlationId` directly from `ctx.envelope`, bridges replies via a lightweight guest `ReplyBridge`, and delivers `AskReply` responses back to the host via `system.sendEnvelope`—allowing any sendable message type to cross isolate boundaries without envelope mixins.
- **Decoupled Request Messages**: Removed mutable `MessageEnvelope` state from user message objects, allowing immutable `Ask` instances to be safely reused across multiple concurrent requests.
- **Transparent Proxy Forwarding**: Updated `supervision`, `isolate_actor`, and `remote` (`ActorNode`) to forward and stash `Envelope` instances directly instead of re-wrapping payloads via `send()`.

### Fixed

- **Circuit Breaker Reply Lifecycle**: Fixed reply routing in `CircuitBreaker` by binding response callbacks at request arrival rather than replying to internal `_CallSucceeded` / `_CallFailed` state-transition envelopes, and removed `Ask` markers from fire-and-forget commands (`ResetCircuitBreaker`, `_AttemptHalfOpen`).
- **Supervisor Stash Cleanup**: Drained remaining stashed envelopes to dead letters when a supervisor terminates permanently.

## 0.1.8

### Added

- **Cancellable Async Invocation Helper & Example (`lib/extensions/invoke.dart`, `example/invoke.dart`):** Extracted standalone `Invoke<Arg, Res>` providing cooperative cancellation via `AbortSignal`, optional diagnostic `name`, deterministic `Scheduler`-backed timeouts (`timeout` / `onTimeout` with `TimeoutException`), automatic listener and timer cleanup upon completion, and a runnable example (`example/invoke.dart`).
- **Functional Behavior State Tracker (`lib/extensions/behavior_state.dart`):** Added lightweight `BehaviorState<State>` providing explicit state-scoped `onExit` cleanup callbacks, synchronous transition listeners (`listen`), and deterministic `dispose()` cleanup for functional `Behavior` actors.
- **Unit Test Suites (`test/extensions/behavior_state_test.dart` & `test/extensions/invoke_test.dart`):** Added unit tests covering state transitions, idempotent and re-entrant listener removal, disposal locking, parent signal cancellation, `TimeoutException` handling, and timer cleanup.
- **Recoverable Actor Exception Base Type (`ActorException`):** Added `ActorException implements Exception` to core (`lib/actors.dart`) so remote and cross-boundary failures deserialized from `AskFailure` can be caught cleanly without triggering `avoid_catching_errors` lints.
- **Standalone JSON Codec Registry (`lib/extensions/json_codec_registry.dart`):** Extracted `JsonCodecRegistry` and `TypeSerializer` into a dedicated extension module with built-in serializers for `null` (`#_null`), Dart primitives (`#_bool`, `#_int`, `#_double`, `#_String`, `#_Duration`, `#_DateTime`), and request-reply outcomes (`#_AskSuccess`, `#_AskFailure`), while rejecting nullable type registrations (`T?`).
- **Cross-Boundary `replyError` & `void`/`null` Reply Tests (`test/extensions/isolate_actor_test.dart`):** Added test coverage for propagating typed business errors (`replyError`) and `void`/`null` responses across isolate boundaries for both `system.askAsync` and `ActorContext.ask`.

### Changed

- **Context-Scoped Termination Hooks (`ActorContext.onStop`):** Moved `onStop` registration out of the `Behavior` constructor and onto `ActorContext.onStop(callback)` (returning a disposer function and throwing `StateError` if the actor is already stopped), ensuring every registered cleanup hook executes during shutdown while collecting any thrown exceptions into `[CleanupError]` logs.
- **Removed `onExit` Lifecycle Hook from Core:** Removed `onExit` from `Behavior`, `ActorContext`, and `ActorCell` to eliminate ambiguity between behavior construction and state transition boundaries in favor of explicit `BehaviorState` and `AbortController` cleanup.
- **Simplified `FsmBehaviorLogic` Internals (`lib/extensions/fsm_behavior_logic.dart`):** Replaced manual timer and controller tracking lists with `Invoke` and a lazy state-scoped `AbortController`, and guarded `toBehavior()` against duplicate materialization (`StateError`).
- **Updated Lifecycle Tests & Functional Session Example (`test/` & `example/session_functional.dart`):** Migrated core lifecycle tests and `example/session_functional.dart` to `ActorContext.onStop` and `BehaviorState`.
- **Single-Port Isolate Proxy & Host Correlation Routing (`lib/extensions/isolate_actor.dart`, `MessageEnvelope`):** Replaced per-request `ReceivePort` allocations in `_IsolateProxySession` with a single shared control port (`_IsolateSend`) and added `_hostCorrelationId` preservation in `MessageEnvelopeUtils` so `ActorContext.ask` correlation IDs survive isolate round-trips without colliding with worker-side `ActorCell` interception.
- **Cross-Isolate Safe `ActorRef` Identity (`lib/src/core/actor_ref.dart`):** Replaced `Object` identity tokens in `ActorRef` with monotonic `int` identifiers so actor references preserve equality across `SendPort` round-trips.
- **Remote `AskReply` Wire Serialization (`lib/extensions/remote.dart`):** Updated `ActorNode` reply bridges (`InboundReplyBridge` and `RemoteReplyBridge`) to serialize `AskSuccess` and `AskFailure` payloads directly via `JsonCodecRegistry` and re-attach them to the caller's original `MessageEnvelope`.
- **Request-Reply Performance & Benchmark (`example/ask_benchmark.dart`):** Verified intra-system throughput across 5 x 10,000 request-reply cycles on a Ryzen 5 1600 VM (`Ping-Pong (send)`: ~58.5 K op/sec / 17.1 µs per round-trip; `system.ask`: ~119.6 K op/sec / 8.4 µs; `ActorContext.ask`: ~163.3 K op/sec / 6.1 µs, peaking at ~247 K op/sec).

## 0.1.7

### Changed

- **Examples (`example/`):** Added short `Future.delayed` pauses prior to `system.terminateAll()` across example scripts. Because actor messaging (`send`) and scheduled timers are asynchronous and non-blocking, calling `system.terminateAll()` immediately in `main()` forcefully tore down the runtime before background mailboxes and async workflows had a chance to execute and produce output.

## 0.1.6

## Added

- **Concurrent Task Coordinator & Example (`lib/extensions/task_coordinator.dart`, `example/task_coordinator.dart`):** Added `TaskCoordinator<Arg, Res>` (`system.spawnTaskCoordinator` / `ctx.spawnTaskCoordinator`) driven by a type-safe `sealed class TaskCoordinatorStrategy` (`TaskCoordinatorStrategy.drop()`, `TaskCoordinatorStrategy.switchLatest()`, and `TaskCoordinatorStrategy.enqueue(bufferCapacity: ..., overflowPolicy: ...)` with `TaskOverflowPolicy`), combining generation-guarded `AbortController` cancellation, optional `Scheduler`-backed debouncing, bounded FIFO queuing with overflow handling, and automatic lifecycle cleanup on actor termination.

## 0.1.5

### Changed

- **Core-Integrated `AskService` & Zero-Actor Actor-to-Actor Ask:** Replaced the external ask extension and temporary responder actor spawning (`tempActor`) for actor-to-actor requests (`ActorContext.ask` / `askAsync`) with a core-integrated `AskService` backed by correlation IDs, deterministic `Scheduler` timers, `DeathWatch` subscriptions, and direct mailbox interception in `ActorCell` (preserving temporary responder actors solely for external non-actor callers).
- **Enhanced Request-Reply Envelope Contract (`MessageEnvelope` & `MessageEnvelopeUtils`):** Superseded the legacy `RequestMessage` / `NoReplyRequest` approach with the unified `MessageEnvelope<Msg, Res>` mixin and `MessageEnvelopeUtils` runtime bridge (`MessagingContract.unbound`, `noReply`, `withReply`), encapsulating reply routing (`replyTo`), correlation IDs, and response payloads directly within the envelope across local, isolate, and remote boundaries.
- **Expanded Ask & Request Test Suite (`test/ask_test.dart`):** Added lifecycle and concurrency test coverage (`ActorContext.ask` out-of-order correlation, reentrant asks, target/parent termination, timeouts, and late-reply interception) alongside existing `system.ask` / `askAsync` checks.

## 0.1.4

### Added

- **Pluggable Remote Transport Contracts (`lib/extensions/remote_transport.dart`):** Introduced transport-agnostic `RemoteTransport`, `RemoteSession`, and `RemoteFrameHandler` abstractions decoupling `ActorNode` from `dart:io` sockets for cross-platform and custom-transport support.
- **In-Memory Virtual Transport (`lib/extensions/in_memory_transport.dart`):** Added pure-Dart `InMemoryTransport` and `InMemoryNetwork` with microtask-scheduled frame delivery, pre-attach frame buffering, and ephemeral `:0` endpoint allocation for fast, deterministic testing without OS port contention.
- **`dart:io` WebSocket Transport (`lib/extensions/websocket_transport.dart`):** Extracted `WebSocketTransport` implementing `RemoteTransport` over `HttpServer` and `WebSocket`, rejecting non-upgrade HTTP requests with `400 Bad Request` and managing active socket lifecycles.
- **Modular Transport & Remote Node Test Suites (`test/extensions/in_memory_transport_test.dart`, `test/extensions/websocket_transport_test.dart`, & `test/extensions/remote_node_test.dart`):** Added isolated transport tests alongside `ActorTestKit`-driven virtual-time lifecycle tests covering request-reply routing, ordered streaming, DeathWatch failure propagation, and deterministic `TimeoutException` cleanup.
- **Actor Event Bus (`ActorEventBus`):** Added a typed Pub-Sub event bus supporting exact type matching, subtype hierarchies (`matchSubtypes`), named topics, and automatic DeathWatch cleanup when subscribers terminate or unsubscribe.
- **Event Bus Examples (`example/event_bus.dart` & `example/event_bus_lifecycle.dart`):** Added examples demonstrating domain event routing and automatic subscription cleanup for UI/screen-scoped actors.
- **Event Bus Test Suite (`test/event_bus_test.dart`):** Added unit tests covering type/topic routing, reentrant unsubscription, dead-subscriber handling, and idempotent cleanup.
- **Actor Circuit Breaker (`CircuitBreaker`):** Added a 3-state (`closed` -> `open` -> `halfOpen`) circuit breaker extension supporting both CPS (`execute`) and `Future`-based (`executeAsync`) execution, deterministic scheduler clock cooldown tracking (`Scheduler.now`), manual resets, and state change callbacks.
- **Deterministic Scheduler Clock (`Scheduler.now` & `ActorSystem.now`):** Exposed monotonic elapsed time (`Duration get now`) on `Scheduler` and `ActorSystem` so time-dependent behaviors and cooldowns stay deterministic across production and `VirtualTimeScheduler` environments.
- **Circuit Breaker Example & Tests (`example/circuit_breaker.dart` & `test/circuit_breaker_test.dart`):** Added a runnable payment gateway example and lifecycle tests covering threshold tripping, fast-fail cooldowns, half-open trial concurrency, and stale timer cancellation.
- **Actor Throttler (`spawnThrottler`):** Added a fixed-window rate-limiting proxy (`ActorSystem.spawnThrottler` and `ActorContext.spawnThrottler`) that forwards up to `maxMessages` per `perDuration`, buffers bursts up to `bufferCapacity`, supports configurable overflow policies (`dropNew`, `dropOldest`, `throwError`), and automatically stops and cancels pending timers when the target actor terminates.
- **Throttler Example & Tests (`example/throttler.dart` & `test/throttler_test.dart`):** Added a push-notification rate-limiter example and lifecycle tests covering burst pacing, overflow eviction policies, dead-target handling, and clean timer disposal.
- **Actor Supervision & Backoff Restarts (`spawnSupervised`):** Added transparent proxy-supervision (`ActorSystem.spawnSupervised` and `ActorContext.spawnSupervised`) preserving a stable `ActorRef<Msg>` across child restarts with four strategies: `StopStrategy`, `EscalateStrategy`, `RestartStrategy` (with deterministic sliding-window rate limits via `Scheduler.now`), and `BackoffRestartStrategy` (exponential backoff with jitter, bounded `StashBuffer` replay during restart delays, and automatic timer cancellation on disposal).
- **Supervision Test Suite (`test/supervision_test.dart`):** Added lifecycle and regression tests covering immediate restarts, exponential backoff with message stashing, stale backoff reset cancellation, multi-tier crash escalation, sliding-window rate limits, and clean timer disposal.
- **Actor Routers & Worker Pools (`spawnPool` & `spawnGroup`):** Added routing actors (`ActorSystem.spawnPool`, `ActorSystem.spawnGroup`, and `ActorContext` equivalents) with `RoundRobinRouting`, `RandomRouting`, `BroadcastRouting`, and `ConsistentHashRouting`, automatic worker respawn on crash (`restartCrashedWorkers`), DeathWatch group pruning, and configurable `EmptyPoolPolicy` (`stopRouter` or `dropMessages`).
- **Router Example & Tests (`example/routers.dart` & `test/routers_test.dart`):** Added a sharded order-pool and broadcast-group example along with unit tests covering all routing strategies, worker crash recovery, duplicate routee pruning, and empty-pool policies.
- **Event Sourcing & Persistence (`createEventSourcedBehavior` & `spawnEventSourced`):** Added deterministic event-sourced actor behaviors (`ActorSystem.spawnEventSourced`, `ActorContext.spawnEventSourced`, and `createEventSourcedBehavior`) with declarative `Effect` commands (`persist`, `persistAll`, `none`, `stop`), interval-based `StateSnapshot` checkpointing, `EventJournal` / `InMemoryEventJournal` storage contracts, monotonic `Scheduler.now` timestamps, and automatic causal `ActorEvent` audit metadata.
- **Persistence Example & Tests (`example/persistence.dart` & `test/persistence_test.dart`):** Added a self-healing bank account example combining Event Sourcing with Supervision, along with unit tests covering causal audit logs, snapshot recovery across crashes, batch `persistAll` snapshot intervals, and graceful `Effect.stop` lifecycle hooks.
- **Actor Sagas & Compensation (`runSaga` & `startSaga`):** Added a multi-step process manager extension (`ActorSystem.runSaga` for `async/await` callers and `ActorContext.startSaga` for non-blocking actor-driven orchestration) that executes sequential `SagaStep` actions and performs automatic reverse-order compensation on failure, reporting `compensatedSteps` and partial `compensationErrors`.
- **Saga Example & Tests (`example/saga.dart` & `test/saga_test.dart`):** Added an e-commerce checkout rollback example and unit tests covering sequential completion, reverse-order compensation, partial compensation failures, actor-driven `startSaga`, and deterministic timeout cancellation.
- **File-Backed JSONL Event Journal & Upcasting (`JsonFileEventJournal` & `UpcastingEventJournal`):** Added durable append-only `.jsonl` event storage with atomic snapshot checkpoints, collision-safe file naming, and schema migration pipelines (`TypedEventUpcaster` & `EventUpcasterChain`).
- **Journal Test Suite (`test/extensions/json_file_journal_test.dart`):** Added persistence and upcasting lifecycle tests.
- **Reactive Stateful Actors (`spawnStateful`, `selectState`, & `toSelectedStream`):** Added Bloc/StateNotifier-style reactive actor behaviors (`ActorSystem.spawnStateful`, `ActorContext.spawnStateful`, and `createStatefulBehavior`) with deduplicated state emissions (`emitOnlyOnChange`), initial snapshot replay (`replayCurrent`), derived slice selectors (`selectState` and `toSelectedStream`), lazy `toStateStream` adapters, independent observer subscription entries, and immediate completion when subscribing to terminated actors.
- **Stateful Actor Example & Tests (`example/stateful_actor.dart` & `test/extensions/stateful_actor_test.dart`):** Added a UI slice-selection example and unit tests covering state deduplication, re-entrant unsubscription inside `onData`, duplicate observer isolation, late subscription cleanup, and child lifecycle propagation.

### Changed

- **Decomposed Remote Remoting into Transport-Agnostic `ActorNode` (`lib/extensions/remote_node.dart`):** Replaced monolithic `lib/extensions/remote.dart` and `ActorNode.bind` with `ActorNode(transport: ...)` and `ActorNode.listen(endpoint)`, delegating wire I/O to pluggable `RemoteTransport` implementations while preserving `expose`, `remoteRef`, `JsonCodecRegistry` serialization, and DeathWatch cleanup.
- **Updated Remote Example (`example/remote_example.dart`):** Updated the runnable remoting example to configure `WebSocketTransport` explicitly on `ActorNode` and demonstrate both immediate and timed-out `askAsync` calls.
- **Refactored Request-Reply Example (`example/request_reply.dart`):** Replaced manual `correlationId` and `pendingOrders` tracking maps with `RequestMessage<AirlineMsg>` and `ActorContext.ask`, decoupling `AirlineMsg` from `OrderMsg` and adding built-in timeout and failure handling.
- **Updated Request-Reply Documentation (`README.md`):** Updated the Request-Reply section to reflect `RequestMessage` location transparency and scoped `ctx.ask` usage.

### Fixed

- **Silent Hang in `ActorNode.remoteRef` Reply Bridges:** Removed the duplicate `replyTimeout` timer from `RemoteReplyBridge` and bound its lifecycle directly to the local `replyTo` actor via `DeathWatch` (`ctx.watch`). Previously, if the bridge expired before `askAsync` timed out (or during debugger pauses), it stopped silently without notifying the caller, causing `askAsync` to hang indefinitely instead of throwing a `TimeoutException`.
- **Clarified Dead-Letter Log Format:** Updated dead-letter log output to include an explicit `reason:` prefix (`dropped (reason: actor stopped)`) for better readability and log parsing.

## 0.1.3

### Added

- **Unified Request-Reply Contract (RequestMessage&NoReplyRequest):** Promoted the request-reply routing contract to the core library via `RequestMessage`(with `replyTo` and `withReplyTo`) and the `NoReplyRequest` convenience mixin for fire-and-forget commands, unifying request-reply (ask, request) messaging for heterogeneous computing, independent of physical actor location (local, isolate, and remote execution boundaries).
- **Dedicated Ask & Request Test Suite (`test/ask_test.dart`):** Added comprehensive unit tests covering successful replies, timeouts, target termination, builder exceptions, invalid reply types, concurrent asks, and parent-child lifecycle cleanup.
- **Isolate Worker vs `compute()` Example (`example/isolate_worker_vs_compute.dart`):** Added a side-by-side demonstration comparing unstoppable `Isolate.run()` / `compute()` execution against `IsolateWorker` with hard mid-work cancellation via `AbortController` / `AbortSignal` and `worker.stop()`.

### Changed

- **Enforced `RequestMessage<Msg>` Across Ask APIs:** Constrained `askInternal`, `ActorSystemExtension.ask`, `ActorSystemExtension.askAsync`, `ActorSystemExtension.request`, and `ActorContext.ask` to require `Msg extends RequestMessage<Msg>`, adding runtime response type validation (`msg is Res`) with descriptive `StateError` reporting.
- **Migrated Isolate Bridge to `RequestMessage<Msg>`:** Replaced the isolate-specific `IsolateMessage<Msg>` interface with the unified `RequestMessage<Msg>` contract across `spawnInIsolate`, `spawnIsolateWorker`, and examples.

## 0.1.2

### Added

- **Isolate Message Contract (`IsolateMessage<Msg>`):** Added the `IsolateMessage<Msg>` interface and `ActorRef.castTo()` method to standardize `replyTo` extraction and bridge rebinding across isolate boundaries with full compile-time type safety.
- **Polymorphic Isolate Actor Example:** Added a new example demonstrating stateful isolate actors with polymorphic request protocols (`IsolateMessage<Msg>`), `request`, and `askAsync`.

### Changed

- **Simplified `spawnInIsolate` API:** Removed manual `extractReplyTo` and `replaceReplyTo` callbacks and the redundant `ReplyMsg` type parameter from `IsolateActorExtension.spawnInIsolate`; message protocols now implement `IsolateMessage<Msg>` directly for automatic bridge routing.
- **Isolate Worker & Examples:** Updated `spawnIsolateWorker` internals and existing isolate examples to use `IsolateMessage<Msg>` and `replyTo.castTo()`.

### Fixed

- **Strict FIFO Message Ordering in `spawnInIsolate`:** Unified message dispatching into a single scheduled drain loop (`enqueue` -> `scheduler.schedule(Duration.zero, flush)` -> `flush`) so messages buffered during isolate startup never race with or overtake subsequent messages.

## 0.1.1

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
