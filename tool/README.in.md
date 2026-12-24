# actor_runtime

Actor model library with typed behaviors and causal event tracking, inspired by Hewitt, Bishop, Steiger, Clinger, Baker, and Agha.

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

* **Architectural Stress-Testing:** Evaluating edge cases in concurrency, lifecycle transitions, and failure recovery.
* **Formal Verification & Modeling:** Cross-checking state machine invariants, causal event semantics, and supervision semantics.
* **From Theory to Implementation:** Translating formal actor semantics and conceptual specifications into idiomatic, production-ready Dart code.
* **Algorithmic & Runtime Optimization:** Refining internal data structures, mailbox scheduling, and causal graph traversal for minimal overhead and higher throughput.
* **Comprehensive Test Generation:** Expanding unit and integration test coverage across asynchronous scenarios and race conditions.
* **Documentation & API Refinement:** Polishing public interfaces, naming consistency, and technical specifications.

## Core Architecture & Philosophy

The library provides a pragmatic, type-safe implementation of the Actor Model tailored for Dart's asynchronous execution model.

* **Independent & Lightweight Actor Systems:** Everything lives and executes inside an `ActorSystem`. Systems are completely self-contained and lightweight - you can spin up as many independent actor systems as needed within a single application or test suite without global state collisions.
* **Behavior-Driven Design:** Actors are not defined by mutable classes, but by declarative, strongly typed `Behavior<Msg>` descriptions. A behavior defines how an actor reacts to incoming immutable messages and can dynamically transition to a new behavior (`become`) for subsequent messages.
* **Location-Transparent References:** An actor is exposed externally only as a strongly typed `ActorRef<Msg>`- an immutable, lightweight address containing no business logic. Interaction happens strictly via asynchronous message passing.
* **Contextual Bridge:** During message processing, an actor receives an `ActorContext<Msg>`. It acts as a dedicated, per-actor bridge to the underlying `ActorSystem`, exposing core primitives (`spawn`, `watch`, `send`, `ask`, `stop`, `scheduleSelf`, etc.) while delegating actual execution and scheduling back to the system.
* **Unified Request-Reply Contract:** Alongside standard messaging (`send`), the core library provides a strongly typed request-reply contract (`RequestMessage<Msg>` and `NoReplyRequest<Msg>`) that unifies `ask` and `request` interactions for heterogeneous computing—independent of physical actor location (local, isolate, or remote).

### Actor Lifecycle & Execution (`ActorCell`)

Under the hood, an actor's runtime state, mailbox, behavior stack, and hierarchy are encapsulated inside an internal `ActorCell`. When a message arrives, the cell dequeues it sequentially, binds the current `ActorContext<Msg>`, invokes the active `Behavior<Msg>`, and handles state transitions or unhandled failures—guaranteeing single-threaded execution semantics per actor without locks.

### Causal Event Model

To ensure deterministic observability and debugging across asynchronous boundaries, message delivery is modeled as a causal arrival event `<T, M, A, P>` based on **Clinger's Actor Event Diagram**:

```dart
const ActorEvent({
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

* **`ActorLifecycleService`:** Manages actor creation, hierarchical parent-child registration, graceful shutdowns, and restart cycles.
* **`DeathWatchService`:** Tracks lifecycle subscriptions (`watch`) and dispatches termination signals (`ActorTerminated`) when watched actors stop.
* **`EventDispatcherService`:** Coordinates mailbox scheduling, message routing, dead-letter handling, and emission of causal `ActorEvent` records.

### Built for Extensibility

The core library stays minimal by design, exposing clean hooks and context primitives that make it straightforward to build rich extensions on top of it:

**Included extensions:**

* `abort_controller`
* `causal_tracer` & `causal_formatters`
* `fsm` & `observable`
* `isolate_actor` & `isolate_worker`
* `test_kit`

**Planned / possible patterns on top of the core:**

* `circuit_breaker`
* `event_bus`
* `persistence`
* `remote`
* `routers`
* `saga`
* `supervision`
* `throttler`

## Examples

### Request-Reply with `replyTo` and Correlation ID

This example demonstrates asynchronous request-reply communication between two functional actors (`airline_service` and `order_service`). Following the classical actor axioms, actors do not store mutable fields—instead, each message handler transforms incoming data and designates the next `Behavior` to process subsequent messages:

* **Typed Protocols:** Messages are modeled as `sealed` class hierarchies (`AirlineMsg` and `OrderMsg`) for exhaustive pattern matching.
* **Explicit Reply Address (`replyTo`):** `CheckSeatsRequest` carries `ctx.self` so the airline actor knows where to send the response without tight coupling.
* **Correlation Tracking (`correlationId`):** Because responses arrive asynchronously and potentially out of order, `order_service` tracks in-flight requests in an immutable map keyed by `correlationId`.
* **Behavior Designation (`become`):** Rather than mutating internal fields, each actor handles a message by transforming its parameters and returning a new `Behavior` instance (or `Behavior.same()` when no change is needed).

{{example:example/request_reply.dart}}

### Session Lifecycle: Functional Behavior Style

This example models a multi-phase client session (`disconnected` -> `connecting` -> `authenticated`) using core functional `Behavior` functions (see the next example for the same workflow implemented declaratively with `FsmBehaviorLogic`):

* **Behavior-per-Phase:** Each session phase is represented by a dedicated `Behavior` factory (`disconnectedState`, `connectingState`, `authenticatedState`) that handles only the messages valid for that phase and returns `Behavior.unhandled()` for others.
* **Ephemeral Child Workers:** During authentication, the actor spawns a short-lived `auth_worker` child actor that validates the token, replies to `ctx.self`, and stops (`Behavior.stopped()`).
* **Lifecycle Hooks (`onExit` & `onStop`):** Entering `authenticatedState` schedules a self-addressed `_InactivityTimeout` timer (`ctx.scheduleSelf`), which is automatically canceled in `onExit` whenever the behavior is replaced, while `onStop` handles final cleanup on termination.

{{example:example/session_functional.dart}}

### Session Lifecycle: Declarative FSM (`FsmBehaviorLogic`)

This example implements the exact same session workflow using `FsmBehaviorLogic` (materialized into a standard `Behavior` via `.toBehavior()`), replacing manual behavior swapping and timer tracking with structured state machine primitives:

* **Explicit State Enum & Pattern Matching:** States are modeled via `SessionState` and handled cleanly with Dart record pattern matching (`switch ((message, state.value))`), including global transitions like `(_, Disconnect())`.
* **Declarative Transitions (`switchState`):** State changes trigger scoped `entry`, `action`, and `exit` hooks automatically without duplicating cleanup logic across message branches.
* **State-Scoped Async Tasks (`invoke` & `AbortSignal`):** Both the authentication check and the inactivity watchdog run inside `invoke((signal) async { ... })`—meaning any pending async work or timer is automatically aborted and cleaned up the moment the actor leaves that state or stops.

{{example:example/session_fsm.dart}}

### Reactive State Machine Facade (`Fsm` + `Observable`)

Going one step further, the `Fsm` facade turns an actor into a standalone, reactive state machine (`Fsm.spawn`) ideal for UI layers and application controllers—no `replyTo` boilerplate or intermediate client actors required:

* **High-Level `Fsm` Facade:** Instead of dealing with raw `ActorRef` addresses, callers interact with a dedicated `Fsm` handle exposing `fsm.send(...)`, `fsm.stop()`, and direct synchronous access to `fsm.state` and `fsm.data`.
* **Reactive `Observable` Model:** Both the machine's current state (`fsm.state`) and fine-grained fields inside `SessionData` (`userId`, `commandCount`, `lastError`) are `Observable` values that notify UI listeners synchronously upon transitions.
* **State-Bound Async Tasks (`invoke`):** Executes async work inside a state and maps its result (`onDone`) or failure (`onError`) to self-sent messages; if the state changes or the machine stops, `signal` is triggered and neither `onDone` nor `onError` will execute.

{{example:example/session_reactive_fsm.dart}}

### Offloading CPU-Bound Work to Isolates (`spawnInIsolate` vs `IsolateWorker`)

This example executes the same CPU-intensive prime-counting computation (`countPrimes`) inside a dedicated `Isolate` while keeping the main isolate's event loop responsive (`Heartbeat` ticks smoothly), contrasting the two isolation levels:

* **Full Actor Bridge (`spawnInIsolate` + `request`):** Spawns a full `Behavior` inside the isolate. Because an actor inside the isolate cannot route messages directly to arbitrary `ActorRef` addresses belonging to the host `ActorSystem`, `extractReplyTo` and `replaceReplyTo` bind a per-request `ReceivePort` on the host to a local `bridgeRef` inside the isolate.
* **Event-Driven Worker Facade (`spawnIsolateWorker` + `execute`):** Built directly on top of `spawnInIsolate`, this facade hides `ActorRef`, message envelopes, and `replyTo` wiring behind a reusable worker handle that delivers results or errors via `onDone` and `onError` callbacks.
* **Immediate Handle & Startup Buffering:** `spawnInIsolate` immediately returns an `ActorRef` and `spawnIsolateWorker` immediately returns an `IsolateWorker` (no `await` required) while the backing `Isolate` boots in the background; any messages sent in the meantime are buffered and flushed once the isolate signals readiness.

{{example:example/isolate_example.dart}}

### Polymorphic Stateful Isolate Actors (`IsolateMessage<Msg>` + `askAsync` / `request`)

This example demonstrates a stateful isolate actor (`createHeavyMathActor`) that maintains internal state across messages (a computation cache and request counter) and handles a polymorphic `sealed class` protocol with different response types (`int`, `String`) as well as fire-and-forget commands (`ClearCache`):

* **Typed Isolate Protocol (`IsolateMessage<Msg>` + `castTo()`):** Implementing `IsolateMessage<Msg>` on the protocol lets `spawnInIsolate` automatically extract `replyTo` targets and rebind isolate bridge references via `copyWith(replyTo)` using `replyTo.castTo()`, keeping each request's `replyTo` strictly typed (`ActorRef<int>`, `ActorRef<String>`) with zero manual routing closures.
* **Compile-Time Exhaustiveness:** Using a `sealed class` protocol ensures the Dart compiler verifies that every message subtype implements `IsolateMessage` and is handled inside the isolate actor's `switch` expression.
* **Multiple Interaction Styles:** Demonstrates event-driven `system.request` callbacks, `Future`-based `system.askAsync` calls (serving cached results immediately without blocking the host event loop), and fire-and-forget `system.send` commands on the same isolate actor.

{{example:example/isolate_polymorphic_actor.dart}}

### Hard Cancellation & Managed Lifecycle (`IsolateWorker` vs `compute()`)

This example runs two sequential 5-step synchronous computations (`_steppedComputation`, 2000 ms total) and triggers an `AbortController` signal at 1000 ms, highlighting the key operational difference between one-shot isolate helpers and a managed `IsolateWorker`:

* **Unstoppable One-Shot Execution (`Isolate.run()` / `compute()`):** Once started, the caller holds only a `Future` with no handle to the underlying `Isolate`. Triggering `AbortSignal` cannot terminate the background thread—it keeps burning CPU through all 5 steps until completion.
* **Immediate Hard Termination (`IsolateWorker` + `worker.stop()`):** Because `IsolateWorker` is backed by a supervised `ActorRef` inside `ActorSystem`, wiring `signal.listen` to `worker.stop()` immediately kills the backing isolate mid-execution (stopping at step 2/5), cancels pending `execute` requests via `onError`, and cleans up temporary ask actors.

{{example:example/isolate_worker_vs_compute.dart}}

### Causal Audit & Event Diagrams (`CausalTracer` & Formatters)

Because `ActorSystem` models every message arrival as a causal `<T, M, A, P>` event (`ActorEvent`), attaching a `CausalTracer` (`onEvent: tracer.record`) captures the execution graph without changing actor logic:

* **Non-Invasive Recording & Indexing:** Stores events in an optional bounded FIFO buffer (`maxEvents`) indexed by event ID, activator ID, creation event ID, and target actor.
* **Graph Queries & Root-Cause Backtracking:** `where(...)` filters recorded events by actor, message type, or ID range, while `causalChainTo(eventId)` reconstructs the ancestor chain back to the earliest retained trigger.
* **ASCII & Mermaid Visualization (`CausalAsciiFormatter` / `CausalMermaidFormatter`):** `toAsciiTrees()` renders indented causal trees (including spawned child actors per event and `precursorId` annotations), and `toMermaidFlowchart()` exports diagrams distinguishing causal activation (`activatorId` solid links) from actor creation (`created`) and mailbox receipt order (`precursor` dotted links).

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
