# actor_runtime

Actor model library with typed behaviors and causal event tracking, inspired by Hewitt, Bishop, Steiger, Clinger, Baker, and Agha.

- [actor\_runtime](#actor_runtime)
  - [Installation](#installation)
  - [About this software](#about-this-software)
  - [Core Architecture \& Philosophy](#core-architecture--philosophy)
    - [Actor Lifecycle \& Execution (`ActorCell`)](#actor-lifecycle--execution-actorcell)
    - [Causal Event Model](#causal-event-model)
    - [Internal System Services](#internal-system-services)
    - [Built for Extensibility](#built-for-extensibility)
  - [Examples](#examples)
    - [Fan-Out / Fan-In Scale \& Memory Benchmark (`send` vs `ActorContext.ask`)](#fan-out--fan-in-scale--memory-benchmark-send-vs-actorcontextask)
    - [Request-Reply with `MessageEnvelope` and \`ActorContext.ask\`\`](#request-reply-with-messageenvelope-and-actorcontextask)
    - [Request-Reply Performance Benchmark (`Ping-Pong` vs `ActorContext.ask` vs `system.ask`)](#request-reply-performance-benchmark-ping-pong-vs-actorcontextask-vs-systemask)
    - [Concurrent Task Coordination (`TaskCoordinator`)](#concurrent-task-coordination-taskcoordinator)
    - [Cancellable Async Invocations with `Invoke` and `AbortController`](#cancellable-async-invocations-with-invoke-and-abortcontroller)
    - [Multi-Phase Functional Actor with `BehaviorState` and `ActorContext.onStop`](#multi-phase-functional-actor-with-behaviorstate-and-actorcontextonstop)
    - [Session Lifecycle: Declarative FSM (`FsmBehaviorLogic`)](#session-lifecycle-declarative-fsm-fsmbehaviorlogic)
    - [Reactive State \& Selectors (`spawnStateful` \& `selectState`)](#reactive-state--selectors-spawnstateful--selectstate)
    - [Offloading CPU-Bound Work to Isolates (`spawnInIsolate` vs `IsolateWorker`)](#offloading-cpu-bound-work-to-isolates-spawninisolate-vs-isolateworker)
    - [Polymorphic Stateful Isolate Actors (`IsolateMessage<Msg>` + `askAsync` / `request`)](#polymorphic-stateful-isolate-actors-isolatemessagemsg--askasync--request)
    - [Hard Cancellation \& Managed Lifecycle (`IsolateWorker` vs `compute()`)](#hard-cancellation--managed-lifecycle-isolateworker-vs-compute)
    - [Causal Audit \& Event Diagrams (`CausalTracer` \& Formatters)](#causal-audit--event-diagrams-causaltracer--formatters)
    - [Pub-Sub Event Bus (`ActorEventBus`)](#pub-sub-event-bus-actoreventbus)
    - [Circuit Breaker (`CircuitBreaker`)](#circuit-breaker-circuitbreaker)
    - [Rate Limiting \& Throttling (`spawnThrottler`)](#rate-limiting--throttling-spawnthrottler)
    - [Supervision \& Fault Tolerance (`spawnSupervised`)](#supervision--fault-tolerance-spawnsupervised)
    - [Routers \& Worker Pools (`spawnPool` \& `spawnGroup`)](#routers--worker-pools-spawnpool--spawngroup)
    - [Event Sourcing \& Persistence (`spawnEventSourced`)](#event-sourcing--persistence-spawneventsourced)
    - [Distributed Workflows \& Sagas (`runSaga` \& `startSaga`)](#distributed-workflows--sagas-runsaga--startsaga)
    - [Location-Transparent Remoting \& Pluggable Transports (`ActorNode`)](#location-transparent-remoting--pluggable-transports-actornode)

## Installation

Add `actor_runtime` to your `pubspec.yaml`:

```bash
dart pub add actor_runtime
```

Import the core runtime:

```dart
import 'package:actor_runtime/actors.dart';
```

## About this software

This library is the result of close engineering collaboration between human architects and AI assistants. While core architectural vision, domain modeling, API design, and final verification are driven by the developers, AI tools were systematically integrated into the development workflow to elevate code quality and reliability:

- **Architectural Stress-Testing:** Evaluating edge cases in concurrency, lifecycle transitions, and failure recovery.
- **Formal Verification & Modeling:** Cross-checking state machine invariants, causal event semantics, and supervision semantics.
- **From Theory to Implementation:** Translating formal actor semantics and conceptual specifications into idiomatic, production-ready Dart code.
- **Algorithmic & Runtime Optimization:** Refining internal data structures, mailbox scheduling, and causal graph traversal for minimal overhead and higher throughput.
- **Comprehensive Test Generation:** Expanding unit and integration test coverage across asynchronous scenarios and race conditions.
- **Documentation & API Refinement:** Polishing public interfaces, naming consistency, and technical specifications.

## Core Architecture & Philosophy

The library provides a pragmatic, type-safe implementation of the Actor Model tailored for Dart's asynchronous execution model.

- **Independent, Lightweight & Deterministic Systems:** Everything lives and executes inside an `ActorSystem`. Systems are completely self-contained and lightweight—spin up as many independent actor systems as needed without global state collisions, and swap the underlying `Scheduler` (with monotonic `now` clock tracking) to run time-dependent logic deterministically in tests.
- **Composable Behavior-Driven Design:** Actors are not defined by mutable classes, but by declarative, strongly typed `Behavior<Msg>` state transitions (`become`). Because behaviors are pure, composable descriptions, higher-level patterns—such as supervision, rate limiting, routing, state machines, and event sourcing—wrap around any actor without altering its core logic.
- **Location-Transparent References:** An actor is exposed externally only as an immutable, lightweight `ActorRef<Msg>` containing no business logic. Callers interact strictly via asynchronous message passing, allowing the exact same actor reference contract to span local mailboxes, background isolates, and pluggable network transports.
- **Contextual Bridge & Lifecycle Supervision:** During message processing, an actor receives an `ActorContext<Msg>`—a dedicated bridge to the runtime exposing core primitives (`spawn`, `watch`, `send`, `ask`, `stop`, `scheduleSelf`, `now`) and `DeathWatch` lifecycle notifications while delegating actual scheduling back to the system.
- **Unified Request-Reply & Causal Observability:** Alongside fire-and-forget messaging (`send`), the core runtime provides a typed request-reply envelope contract (`MessageEnvelope<Msg, Res>` backed by an integrated `AskService`—correlating actor-to-actor replies directly in the caller's mailbox without spawning intermediate actors, while unifying `ask` and `askAsync` across local, isolate, and remote boundaries, paired with non-invasive causal `<T, M, A, P>` event hooks (`onEvent`) for end-to-end tracing.

### Actor Lifecycle & Execution (`ActorCell`)

Under the hood, an actor's runtime state, mailbox, behavior stack, and hierarchy are encapsulated inside an internal `ActorCell`. When a message arrives, the cell dequeues it sequentially, binds the current `ActorContext<Msg>`, invokes the active `Behavior<Msg>`, and handles state transitions or unhandled failures—guaranteeing single-threaded execution semantics per actor without locks.

### Causal Event Model

To ensure deterministic observability and debugging across asynchronous boundaries, message delivery is modeled as a causal arrival event `<T, M, A, P>` based on **Clinger's Actor Event Diagram**:

```dart
ActorEvent({
  required this.id,
  required this.target,      // T: Target actor receiving the message
  required this.message,     // M: Immutable message payload
  required this.activatorId, // A: Event that triggered/sent this message
  required this.precursorId, // P: Previous event processed by the same target
});
```

Tracking both the causal activator (`A`) and local precursor (`P`) allows reconstructing the exact partial ordering of events across the entire system.

### Internal System Services

The `ActorSystem` kernel delegates cross-cutting runtime responsibilities to dedicated internal services:

- **`ActorLifecycleService`:** Manages actor creation, hierarchical parent-child registration and graceful shutdowns
- **`DeathWatchService`:** Tracks lifecycle subscriptions (`watch`) and dispatches termination signals (`ActorTerminated`) when watched actors stop.
- **`EventDispatcherService`:** Coordinates mailbox scheduling, message routing, dead-letter handling, and emission of causal `ActorEvent` records.
- **`AskService`:** Coordinates request-reply lifecycles (`ask` / `askAsync`), correlation IDs, `Scheduler` timeouts, and `DeathWatch` failure propagation—intercepting actor-to-actor replies directly in `ActorCell` while managing temporary responder actors for external callers.

### Built for Extensibility

The core library stays minimal by design, exposing clean hooks and context primitives that make it straightforward to build rich extensions on top of it:

**Included extensions:**

| Extension | Description |
| :--- | :--- |
| `actor_test_kit` | Deterministic test harness (`ActorTestKit`, `ActorProbe`) with virtual clock, probes, and dead-letter assertions. |
| `causal_formatters` | ASCII and Mermaid diagram renderers for causal trace graphs. |
| `causal_tracer` | Lamport/Clinger causal event recording (`CausalTracer`) for message flows and actor lifecycles. |
| `circuit_breaker` | Fault-tolerance wrapper that trips open on repeated failures and probes recovery. |
| `event_bus` | Typed publish-subscribe event bus for decoupled intra-system notifications. |
| `event_upcasting` | Schema migration pipeline for transforming legacy persisted events on replay. |
| `fsm_behavior_logic` | Declarative base class (`FsmBehaviorLogic`) for authoring finite state machine actor logic with state transitions, hooks, and scoped `invoke` tasks. |
| `fsm` | Public facade (`Fsm`, `spawnFsm`) exposing an `FsmBehaviorLogic`-backed actor with reactive `Observable` state and `data` access. |
| `in_memory_transport` | Zero-socket in-memory `RemoteTransport` (`InMemoryTransport`) with configurable simulated network latency. |
| `isolate_actor` | Spawns stateful actors backed by dedicated physical Dart `Isolate`s (`spawnInIsolate`). |
| `isolate_worker` | Dedicated single-task background `Isolate` execution (`spawnIsolateWorker`, `IsolateWorker`) with explicit `stop()` cancellation. |
| `json_file_journal` | File-backed JSON event and snapshot persistence journal (`JsonFileEventJournal`). |
| `persistence` | Event-sourced actor behavior (`PersistentBehavior`) with replay and snapshotting. |
| `remote_node` | Location-transparent remote actor networking (`ActorNode`, `remoteRef`, `expose`). |
| `remote_transport` | Pluggable transport abstraction (`RemoteTransport`) for `ActorNode` communication. |
| `routers` | Pool and group message routing strategies (round-robin, random, broadcast, consistent hash). |
| `saga` | Multi-step distributed workflow coordinator with compensating rollback actions. |
| `stateful` | Bloc / StateNotifier-style `Behavior` (`createStatefulBehavior`) managing reactive `State` driven by commands. |
| `supervision` | Child fault-recovery supervision (`spawnSupervised`, `RestartStrategy`, `BackoffRestartStrategy`) behind a stable `ActorRef`. |
| `task_coordinator` | Bounded-concurrency worker pool coordinator for parallel batch task execution. |
| `throttler` | Token-bucket and rate-limiting message throttler for backpressure control. |
| `type_registry` | Type serialization registry (`TypeRegistry`, `TypedSerializer`) for converting payloads to and from JSON-compatible maps. |
| `websocket_transport` | Real TCP/WebSocket `RemoteTransport` implementation (`WebSocketTransport`) over `dart:io` `HttpServer` and `WebSocket`. |

**Primitives & utilities:**

| Module | Description |
| :--- | :--- |
| `abort_controller` | Cooperative cancellation primitives (`AbortController`, `AbortSignal`) for async workflows. |
| `behavior_state` | State-scoped lifecycle tracker (`BehaviorState`) with deterministic `onExit` cleanup callbacks. |
| `invoke` | Cancellable async invocation helper (`Invoke`) with `Scheduler`-backed timeouts and automatic cleanup. |
| `observable` | Lightweight reactive value holder (`Observable`) with synchronous change notifications. |

## Examples

### Fan-Out / Fan-In Scale & Memory Benchmark (`send` vs `ActorContext.ask`)

This benchmark evaluates actor lifecycle throughput, per-actor memory footprint, and high-concurrency scatter-gather latency across scaling cohorts (`1,000` to `50,000` concurrent actors) using a monotonic `Stopwatch` and `ProcessInfo.currentRss`:

- **Actor Lifecycle & RSS Footprint (`spawn` / `stop`):** Measures bulk actor instantiation and teardown rates alongside net resident memory delta (`Bytes / actor`) to verify `O(1)` registry and `DeathWatch` scaling under tens of thousands of live cells.
- **Concurrent Scatter-Gather (`Fan-Out/In` via `send`):** Dispatches parallel fire-and-forget work waves from a coordinator to `N` worker actors with checksum verification, stressing `DefaultScheduler` FIFO batch draining under burst contention.
- **High-Concurrency Correlated Ask (`Fan-Out/In` via `ActorContext.ask`):** Contrasts raw message fan-out against `N` simultaneous in-flight `ask` requests within a single `_OwnerBucket`, measuring the combined cost of concurrent timeout scheduling and per-target `DeathWatch` subscriptions.

{{example:example/fanout_benchmark.dart}}

### Request-Reply with `MessageEnvelope` and `ActorContext.ask``

This example demonstrates asynchronous request-reply communication between two functional actors (`airline_service` and `order_service`). Following the classical actor axioms, actors do not store mutable fields—instead, each message handler transforms incoming data and designates the next `Behavior` to process subsequent messages:

- **Typed Protocols & Location Transparency (`MessageEnvelope`):** Messages are modeled as `sealed` class hierarchies (`AirlineMsg` and `OrderMsg`) for exhaustive pattern matching. Request commands implement `IMessageEnvelope` and mix in `MessageEnvelope<AirlineMsg, SeatsAvailabilityReply>`, encapsulating reply routing (`replyTo`), correlation IDs, and response payloads in place so replies route seamlessly whether `airline_service` runs locally, in a separate isolate, or over a remote transport.
- **Zero-Actor Scoped Ask (`ctx.ask`):** Rather than manually tracking correlation maps, coupling `AirlineMsg` to `OrderMsg`, or spawning temporary child responder actors, `order_service` uses `ctx.ask` backed by the core `AskService`. Replies are correlated automatically and intercepted directly inside `ActorCell` before reaching `Behavior`, while each request's context (`orderId`, `flightNumber`) is safely captured in the mapper callbacks (`onDone` / `onError`) and piped back via `ctx.send(ctx.self, ...)` with built-in `Scheduler` timeouts and `DeathWatch` termination handling.
- **Behavior Designation (`become`):** Rather than mutating internal fields, each actor handles a message by transforming its parameters and returning a new `Behavior` instance (or `Behavior.same()` when no change is needed).

{{example:example/request_reply.dart}}

### Request-Reply Performance Benchmark (`Ping-Pong` vs `ActorContext.ask` vs `system.ask`)

This benchmark measures the runtime overhead of three request-reply strategies across multi-cycle workloads using a monotonic `Stopwatch`:

- **Raw Mailbox Baseline (`Ping-Pong`):** Measures pure actor-to-actor message passing (`send` -> `send`) with an explicit `replyTo` reference and zero correlation, timer, or `DeathWatch` bookkeeping.
- **In-Cell Correlated Ask (`ActorContext.ask`):** Evaluates the zero-actor request-reply path inside `AskService`, where `MessageEnvelope` carries the `correlationId` and response payload directly back to the caller's mailbox for immediate interception by `ActorCell`—achieving near-baseline throughput without spawning temporary responder actors.
- **External Boundary Ask (`system.ask`):** Contrasts actor-to-actor correlation against non-actor callers at the system boundary, which spawn a short-lived temporary responder actor per request to bridge external callback execution with the asynchronous actor runtime.

{{example:example/ask_benchmark.dart}}

### Concurrent Task Coordination (`TaskCoordinator`)

This example demonstrates how `TaskCoordinator` eliminates race conditions, stale responses, duplicate executions, and unbounded queue growth across asynchronous workflows without boilerplate message classes or manual boolean locks—backed by single-threaded actor mailbox serialization and strict internal state transitions:

- **Switch Latest & Debounce (`TaskCoordinatorStrategy.switchLatest()`):** Models a live search workflow (`"da"` -> `"dart"` -> `"da"`) where rapid inputs reset a deterministic `Scheduler` debounce window, abort in-flight work via `AbortController`, and advance an internal generation counter so slow, out-of-order responses (`#1 "da"`) are discarded automatically without overwriting newer UI state.
- **Async Mutex / Double-Submit Guard (`TaskCoordinatorStrategy.drop()`):** Prevents duplicate execution while an asynchronous operation is in flight—ignoring repeated taps (`onDropped`) until the active `Future` settles, regardless of how long the network call takes.
- **Bounded Sequential Execution (`TaskCoordinatorStrategy.enqueue(...)`):** Buffers concurrent triggers in a bounded FIFO queue governed by an explicit `TaskOverflowPolicy` (`TaskOverflowPolicy.dropNew` in this walkthrough), executing accepted tasks strictly in order while discarding excess bursts (`step-4`) via `onDropped` once `bufferCapacity` is reached.

{{example:example/task_coordinator.dart}}

### Cancellable Async Invocations with `Invoke` and `AbortController`

This example demonstrates running cancellable asynchronous operations inside a functional actor (`loader`) without blocking its mailbox or leaking in-flight tasks when deadlines expire or the actor stops:

- **Cooperative Cancellation & Actor Lifecycle (`AbortController` & `ctx.onStop`):** A single `AbortController` is created during actor setup and wired to `ctx.onStop(actorAbort.abort)`. Every `Invoke` receives `actorAbort.signal`, ensuring all in-flight asynchronous operations are immediately aborted if the actor terminates before completion.
- **Per-Invocation Deadlines & Result Piping (`Invoke`):** Rather than manually managing `Timer` instances, tracking abort flags, or guarding against late completions, each `LoadProfile` command delegates execution to `Invoke<String, String>` backed by `ctx.scheduler.schedule`. `Invoke` propagates an inner `AbortSignal` into `_fetch` and pipes the result back to the actor's mailbox via `ctx.send(ctx.self, ...)` across `onDone`, `onError`, and `onTimeout` (aborting the inner signal with a `TimeoutException` when `timeout` expires).
- **Single-Result Guarantee:** Once an invocation completes, fails, times out, or is aborted by its parent signal, all remaining timers and signal listeners are cleaned up automatically and any late completion is suppressed.

{{example:example/invoke.dart}}

### Multi-Phase Functional Actor with `BehaviorState` and `ActorContext.onStop`

This example demonstrates modeling a multi-phase connection lifecycle (`disconnected` -> `connecting` -> `authenticated`) using pure state functions, an actor-scoped termination hook, and an external state tracker without heavy FSM boilerplate:

- **Explicit State Functions & Sealed Protocols:** Messages are modeled as a `sealed` class hierarchy (`SessionMsg`), while each phase (`disconnectedState`, `connectingState`, `authenticatedState`) is a standalone function returning a `Behavior<SessionMsg>` so invalid commands for the current phase naturally resolve to `Behavior.unhandled()`.
- **State-Scoped Cleanup (`BehaviorState`):** Rather than coupling exit hooks to core `Behavior` transitions, a lightweight `BehaviorState<SessionPhase>` tracks the active phase and executes state-scoped `onExit` cleanup callbacks (such as cancelling the inactivity timer when leaving `authenticatedState`).
- **Actor-Scoped Termination & Child Workers (`ctx.onStop` & `ctx.spawn`):** During setup (`createSessionBehavior`), `fsm.dispose` is bound once to `ctx.onStop(...)` so active state resources are cleaned up if the actor stops abruptly, while authentication runs inside an ephemeral child worker (`auth_worker`).

{{example:example/session_functional.dart}}

### Session Lifecycle: Declarative FSM (`FsmBehaviorLogic`)

This example implements the exact same session workflow using `FsmBehaviorLogic` (materialized into a standard `Behavior` via `.toBehavior()`), replacing manual behavior swapping and timer tracking with structured state machine primitives:

- **Explicit State Enum & Pattern Matching:** States are modeled via `SessionState` and handled cleanly with Dart record pattern matching (`switch ((message, state.value))`), including global transitions like `(_, Disconnect())`.
- **Declarative Transitions (`switchState`):** State changes trigger scoped `entry`, `action`, and `exit` hooks automatically without duplicating cleanup logic across message branches.
- **State-Scoped Async Tasks (`invoke` & `AbortSignal`):** Both the authentication check and the inactivity watchdog run inside `invoke((signal) async { ... })`—meaning any pending async work or timer is automatically aborted and cleaned up the moment the actor leaves that state or stops.

{{example:example/session_fsm.dart}}

### Reactive State & Selectors (`spawnStateful` & `selectState`)

`spawnStateful` brings Bloc / StateNotifier-style state management into the actor model without coupling your actor's core loop to Dart `Stream`s. An actor holds an immutable `State`, transitions synchronously on each incoming `Cmd`, and pushes updates only when state actually changes:

- **Zero-Allocation Push Observers (`subscribeState` & `ActorObserver`):** Attach lightweight callbacks with optional initial snapshot replay (`replayCurrent: true`) and automatic change deduplication (`emitOnlyOnChange: true`).
- **Fine-Grained Slice Selectors (`selectState` & `toSelectedStream`):** Subscribe to a derived slice of state (such as `state.name` or `state.unreadNotifications`) so observers and UI widgets rebuild only when their specific slice changes.
- **Lazy Dart `Stream` Bridges (`toStateStream`):** Expose actor state or selected slices as standard lazy `Stream`s that subscribe on `listen` and unsubscribe cleanly on `cancel`.

{{example:example/stateful_actor.dart}}

### Offloading CPU-Bound Work to Isolates (`spawnInIsolate` vs `IsolateWorker`)

This example executes the same CPU-intensive prime-counting computation (`countPrimes`) inside a dedicated `Isolate` while keeping the main isolate's event loop responsive (`Heartbeat` ticks smoothly), contrasting the two isolation levels:

- **Full Actor Bridge (`spawnInIsolate` + `ask`):** Spawns a full `Behavior` inside the isolate using a `MessageEnvelope` protocol (`HeavyMathMsg` / `ComputePrimeCount`). Because a worker actor inside the isolate cannot route replies directly to `ActorRef` addresses belonging to the host `ActorSystem`, the isolate bridge uses `MessageEnvelopeUtils.rebindReplyTo` in place to bind a per-request reply bridge on the host to a local proxy `ActorRef` inside the isolate—avoiding message cloning while `msg.reply(ctx, count)` routes results transparently across the isolate boundary.
- **Event-Driven Worker Facade (`spawnIsolateWorker`):** Built directly on top of `spawnInIsolate`, this facade hides `ActorRef` addresses and custom `MessageEnvelope` protocols behind a dedicated worker handle (`IsolateWorker`) that executes a pure function (`countPrimes`) with a configured timeout and delivers results or errors via `onDone` and `onError` callbacks.
- **Immediate Handle & Startup Buffering:** `spawnInIsolate` immediately returns an `ActorRef` and `spawnIsolateWorker` immediately returns an `IsolateWorker` (no `await` required) while the backing `Isolate` boots in the background; any messages sent in the meantime are buffered and flushed once the isolate signals readiness.

{{example:example/isolate_example.dart}}

### Polymorphic Stateful Isolate Actors (`IsolateMessage<Msg>` + `askAsync` / `request`)

This example demonstrates a stateful isolate actor (`createHeavyMathActor`) that maintains internal state across messages (a computation cache and request counter) and handles a polymorphic `sealed class` protocol with different response types (`int`, `String`) as well as fire-and-forget commands (`ClearCache`):

- **Typed Isolate Protocol (`MessageEnvelope<Msg, Res>`):** Implementing `IMessageEnvelope` on the sealed root protocol and mixing in `MessageEnvelope<HeavyMathMsg, Res>` on each command lets `spawnInIsolate` bind and rebind reply targets in place via `MessageEnvelopeUtils.rebindReplyTo` without message cloning or manual `copyWith` boilerplate, while keeping each request's response type strictly typed (`int`, `String`, `void`) via `msg.reply(ctx, ...)`.
- **Compile-Time Exhaustiveness:** Using a `sealed class` protocol ensures the Dart compiler verifies that every message subtype implements `IMessageEnvelope` and is handled inside the isolate actor's `switch` expression.
- **Multiple Interaction Styles:** Demonstrates event-driven `system.ask` callbacks, `Future`-based `system.askAsync` calls (serving cached results immediately without blocking the host event loop), and fire-and-forget `system.send` commands (`MessagingContract.noReply`) on the same isolate actor.

{{example:example/isolate_polymorphic_actor.dart}}

### Hard Cancellation & Managed Lifecycle (`IsolateWorker` vs `compute()`)

This example runs two sequential 5-step synchronous computations (`_steppedComputation`, 2000 ms total) and triggers an `AbortController` signal at 1000 ms, highlighting the key operational difference between one-shot isolate helpers and a managed `IsolateWorker`:

- **Unstoppable One-Shot Execution (`Isolate.run()` / `compute()`):** Once started, the caller holds only a `Future` with no handle to the underlying `Isolate`. Triggering `AbortSignal` cannot terminate the background thread—it keeps burning CPU through all 5 steps until completion.
- **Immediate Hard Termination (`IsolateWorker` + `worker.stop()`):** Because `IsolateWorker` is backed by a supervised `ActorRef` inside `ActorSystem`, wiring `signal.listen` to `worker.stop()` immediately kills the backing isolate mid-execution (stopping at step 2/5), cancels pending `execute` requests via `onError`, and cleans up temporary ask actors.

{{example:example/isolate_worker_vs_compute.dart}}

### Causal Audit & Event Diagrams (`CausalTracer` & Formatters)

Because `ActorSystem` models every message arrival as a causal `<T, M, A, P>` event (`ActorEvent`), attaching a `CausalTracer` (`onEvent: tracer.record`) captures the execution graph without changing actor logic:

- **Non-Invasive Recording & Indexing:** Stores events in an optional bounded FIFO buffer (`maxEvents`) indexed by event ID, activator ID, creation event ID, and target actor.
- **Graph Queries & Root-Cause Backtracking:** `where(...)` filters recorded events by actor, message type, or ID range, while `causalChainTo(eventId)` reconstructs the ancestor chain back to the earliest retained trigger.
- **ASCII & Mermaid Visualization (`CausalAsciiFormatter` / `CausalMermaidFormatter`):** `toAsciiTrees()` renders indented causal trees (including spawned child actors per event and `precursorId` annotations), and `toMermaidFlowchart()` exports diagrams distinguishing causal activation (`activatorId` solid links) from actor creation (`created`) and mailbox receipt order (`precursor` dotted links).

{{example:example/causal_audit.dart}}

```txt
[evt#1] checkout<NIL, 0> : PlaceOrder (PlaceOrder(ORD-77, \$150)) [P: NIL]
├─* (spawned) payment_worker<evt#1, 0>
├─* (spawned) inventory_worker<evt#1, 1>
├─▶ [evt#2] payment_worker<evt#1, 0> : int (150) [P: evt#1]
│   └─▶ [evt#4] checkout<NIL, 0> : PaymentApproved (PaymentApproved(ORD-77)) [P: evt#1]
└─▶ [evt#3] inventory_worker<evt#1, 1> : String (ORD-77) [P: evt#1]
    └─▶ [evt#5] checkout<NIL, 0> : InventoryReserved (InventoryReserved(ORD-77)) [P: evt#4]
```

```mermaid
flowchart TD
  E1["evt#1: checkout<NIL, 0>\nPlaceOrder"]
  EXT((External)) -->|activates| E1
  E2["evt#2: payment_worker<evt#1, 0>\nint"]
  E1 -->|activates| E2
  E1 -.->|created| E2
  E3["evt#3: inventory_worker<evt#1, 1>\nString"]
  E1 -->|activates| E3
  E1 -.->|created| E3
  E4["evt#4: checkout<NIL, 0>\nPaymentApproved"]
  E2 -->|activates| E4
  E1 -.->|precursor| E4
  E5["evt#5: checkout<NIL, 0>\nInventoryReserved"]
  E3 -->|activates| E5
  E4 -.->|precursor| E5
```

### Pub-Sub Event Bus (`ActorEventBus`)

`ActorEventBus` decouples event producers from consumers so modules can broadcast domain facts without holding direct references to every interested actor. Under the hood, it runs as a lightweight actor that tracks active subscribers via DeathWatch and automatically purges subscriptions when a subscriber terminates or unsubscribes—preventing memory leaks and `DeadLetter` warnings in UI/Flutter lifecycles:

- **Typed & Hierarchical Routing:** Subscribe to an exact event class (`matchSubtypes: false`) or an entire `sealed` event hierarchy (`matchSubtypes: true`).
- **Topic Channels:** Route events to named channels (e.g., `'orders.vip'`, `'ui.cart_badge'`) filtered by payload type `E`.
- **Automatic Lifecycle Cleanup:** Stopping a subscriber actor automatically removes all of its type and topic subscriptions via DeathWatch—no manual `dispose` or `cancel` bookkeeping required.

{{example:example/event_bus.dart}}

For UI-oriented applications (such as Flutter), screen- or widget-scoped actors can subscribe on mount and simply stop when the view disposes:

{{example:example/event_bus_lifecycle.dart}}

### Circuit Breaker (`CircuitBreaker`)

`CircuitBreaker` protects external services (HTTP APIs, databases, payment gateways) from cascading failures by wrapping calls in a 3-state state machine (`closed` -> `open` -> `halfOpen`):

- **Failure Threshold & Fast-Fail (`closed` -> `open`):** After `maxFailures` consecutive errors, the breaker trips to `open` and rejects subsequent calls immediately with `CircuitBreakerOpenException` (including `remainingCooldown` computed from the deterministic `Scheduler.now` clock) without invoking the underlying task.
- **Controlled Recovery (`open` -> `halfOpen` -> `closed`):** Once `resetTimeout` elapses, a single probe call is permitted while concurrent calls continue to fail fast. If the probe succeeds, the breaker closes; if it fails, it re-opens immediately.
- **Dual API (CPS & Async):** External callers can use `executeAsync` (with `async/await`) or non-blocking CPS `execute`, while actors inside a `Behavior` can send `ExecuteProtected` directly to `breaker.ref` via `ctx.ask`.

{{example:example/circuit_breaker.dart}}

### Rate Limiting & Throttling (`spawnThrottler`)

`spawnThrottler` wraps any `ActorRef<Msg>` in a rate-limiting proxy that caps delivery to at most `maxMessages` per `perDuration` window. It protects downstream workers (notification gateways, telemetry batchers, UI renderers) from message bursts without changing the target actor's protocol:

- **Burst Pacing:** Messages up to `maxMessages` are forwarded immediately; excess messages are queued and drained smoothly across subsequent time windows.
- **Bounded Buffer & Overflow Policies:** Configure `bufferCapacity` and choose how excess load is handled via `ThrottleOverflowPolicy` (`dropNew`, `dropOldest`, or `throwError`).
- **Automatic Lifecycle Cleanup:** Watches `target` via DeathWatch and automatically stops itself (cancelling any pending refill timers) when the target or parent actor terminates.

{{example:example/throttler.dart}}

### Supervision & Fault Tolerance (`spawnSupervised`)

In a standard actor (`system.spawn`), an unhandled exception terminates the actor permanently—any subsequent messages sent to its `ActorRef` end up in `DeadLetters` unless callers manually watch and rewire references.

`spawnSupervised` solves this by wrapping a child actor behind a transparent supervisor proxy that preserves a **single, stable `ActorRef<Msg>`** across crashes and restarts:

- **`RestartStrategy`:** Immediately respawns the crashed child while keeping the external `ActorRef` valid, optionally enforcing a sliding-window rate limit (`maxRestarts` within `withinTimeRange`) tracked on the deterministic `Scheduler.now` clock.
- **`BackoffRestartStrategy`:** Delays restarts with exponential backoff and random jitter (`minBackoff`, `maxBackoff`, `randomFactor`), buffering incoming messages (including `ask` requests) in a bounded `StashBuffer` and replaying them in FIFO order once the new child generation starts.
- **`StopStrategy` & `EscalateStrategy`:** Either terminates the supervisor permanently (`StopStrategy`) or rethrows the uncaught child exception so a parent supervisor can restart an entire subtree (`EscalateStrategy`).

{{example:example/supervision.dart}}

### Routers & Worker Pools (`spawnPool` & `spawnGroup`)

When a single actor becomes a bottleneck—or when you want to partition state by key without locks—a router distributes incoming messages across multiple worker actors behind a single `ActorRef<Msg>`:

- **Managed Worker Pools (`spawnPool`):** Spawns and supervises `poolSize` child workers automatically. If a worker crashes with an unhandled exception, the pool respawns a fresh replacement in that slot (`restartCrashedWorkers: true`) while callers continue sending to the same router `ActorRef`.
- **Standalone Groups (`spawnGroup`):** Routes messages across pre-existing actors (`routees`) and watches them via DeathWatch, automatically removing terminated workers from the active rotation.
- **Built-In Routing Strategies:**
  - `RoundRobinRouting` — distributes messages evenly in circular order.
  - `ConsistentHashRouting` — routes messages with the same key (e.g., `customerId` or `roomId`) to the exact same worker so each shard can maintain local state safely.
  - `BroadcastRouting` — delivers every message to all active workers at once (e.g., config reloads or cache invalidation).
  - `RandomRouting` — picks an active worker uniformly at random.

{{example:example/routers.dart}}

### Event Sourcing & Persistence (`spawnEventSourced`)

`spawnEventSourced` (and `createEventSourcedBehavior`) enables actors to persist every state transition as an immutable sequence of domain events in an `EventJournal`. When paired with `spawnSupervised`, a crashed actor automatically recovers its exact state on restart by loading the latest `StateSnapshot` and replaying subsequent events:

- **Declarative Command Effects (`Effect`):** Your `commandHandler` stays pure and returns `Effect.persist(event)`, `Effect.persistAll(events)`, `Effect.none()`, or `Effect.stop()` with optional `thenRun` side-effect callbacks (such as responding to the caller via `cmd.reply(ctx, ...)`).
- **Automatic Snapshots & Fast Replay:** Configure `snapshotEvery` to checkpoint `StateSnapshot` records automatically, minimizing replay time on startup or after a crash.
- **Built-In Causal Audit Trail:** Every `PersistedEnvelope` records its monotonic `Scheduler.now` timestamp alongside the triggering `ActorEvent` metadata (`causalEvent`), giving you end-to-end traceability out of the box.

{{example:example/persistence.dart}}

### Distributed Workflows & Sagas (`runSaga` & `startSaga`)

When a business workflow spans multiple actors or external services (such as reserving inventory, charging a card, and booking delivery), a failure halfway through requires rolling back earlier steps. `runSaga` (and `ActorContext.startSaga` inside a `Behavior`) spawns a short-lived coordinator actor to orchestrate the workflow safely:

- **Sequential Execution & State Threading:** Each `SagaStep` receives the context produced by the previous step (`TContext`) and advances the workflow only upon success.
- **Automatic Reverse-Order Compensation:** If any step throws synchronously or fails asynchronously, the coordinator executes the `compensate` handlers of all previously completed steps in strict reverse order and reports both `compensatedSteps` and any `compensationErrors` via `SagaCompensated`.
- **Non-Blocking Actor & Async APIs:** External callers can `await system.runSaga(...)` with a configurable `timeout`, while parent actors can call `ctx.startSaga(...)` to receive the `SagaResult` directly in their mailbox without blocking.

{{example:example/saga.dart}}

### Location-Transparent Remoting & Pluggable Transports (`ActorNode`)

`ActorNode` extends location transparency across processes and network hosts over a pluggable **`RemoteTransport`** abstraction (`lib/extensions/remote.dart`). Callers interact with remote actors through a standard typed `ActorRef<Msg>`—using `send`, `ask`, or `askAsync`—without knowing whether the target lives locally or on another machine, and without coupling actor logic to a specific wire protocol:

- **Pluggable Transport Architecture (`RemoteTransport` & `RemoteSession`):** `ActorNode` (`lib/extensions/remote.dart`) is completely decoupled from `dart:io` sockets. Swap transports with a single parameter:
  - **`WebSocketTransport` (`lib/extensions/websocket_transport.dart`):** Production-ready `dart:io` HTTP/WebSocket transport (`node.listen('127.0.0.1:0')` / `node.remoteRef('ws://...', 'greeter')`) supporting both text (`String`) and binary (`List<int>`) frames for cross-process and cross-host communication.
  - **`InMemoryTransport` (`lib/extensions/in_memory_transport.dart`):** Pure-Dart virtual transport backed by `InMemoryNetwork` for fast, deterministic multi-node tests (`ActorTestKit`) and Web/Wasm environments without OS port contention.
  - **Custom Transports:** Implement `RemoteTransport` and `RemoteSession` to plug in raw TCP, gRPC streams, or browser WebSockets without changing any actor or routing code.
- **Expose & Connect (`listen`, `expose`, & `remoteRef`):** Bind an `ActorNode` to any transport endpoint, publish local actors under named string paths (`node.expose('greeter', ref)`), and obtain typed proxy references from any peer (`node.remoteRef(endpoint, 'greeter')`).
- **Automatic Request-Reply & Error Bridging:** Messages mixing in `MessageEnvelope` automatically wire ephemeral `DeathWatch`-bound reply bridges (`RemoteReplyBridge` / `InboundReplyBridge`) that serialize `AskSuccess` and `AskFailure` results across the wire—propagating both `null`/`void` responses and `msg.replyError(...)` failures (surfaced on the caller as `ActorException`), as well as caller-side `timeout` cancellation.
- **Type-Safe Serialization & Pluggable Wire Codecs (`lib/extensions/type_registry.dart`):** Register `TypedSerializer` adapters in `TypeRegistry` once to convert domain messages into JSON-compatible maps (with built-in support for `null`, Dart primitives, `Duration`, `DateTime`, and `AskReply`, shared with persistence journals). Pair the registry with any `Codec<Object?, Object?>` (such as `dart:convert`'s `json` for text frames or `json.fuse(utf8)` / MessagePack for binary frames) to encode and decode frames across nodes without coupling domain models to a specific wire format.

{{example:example/remote.dart}}
