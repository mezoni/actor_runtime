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

[example/fanout_benchmark.dart](https://github.com/mezoni/actor_runtime/blob/main/example/fanout_benchmark.dart)

```dart
import 'dart:async';
import 'dart:io';

import 'package:actor_runtime/actors.dart';

final List<int> _actorCounts = List<int>.of([1000, 10000, 50000]);
const int _cycles = 3;

Future<void> main() async {
  print('=== Benchmark: Fan-Out / Fan-In (Scale & Memory) ===');
  print('Mode: ${Platform.executable.contains('dart') ? 'JIT' : 'AOT'}');
  print('Cycles per scale: $_cycles\n');

  final system = ActorSystem(enableCausalTracing: false);

  // Warmup
  await _runScaleBenchmark(system, 1000, isWarmup: true);

  for (final count in _actorCounts) {
    print('================================================================');
    print('Scale: $count concurrent actors');
    print('================================================================');
    await _runScaleBenchmark(system, count, isWarmup: false);
    print('');
  }

  await Future<void>.delayed(const Duration(milliseconds: 200));
  system.terminateAll();
}

// ============================================================================
// Messages
// ============================================================================

sealed class _WorkerMsg {
  const _WorkerMsg();
}

final class _WorkSend extends _WorkerMsg {
  final int value;
  final ActorRef<_CoordinatorMsg> replyTo;

  const _WorkSend(this.value, this.replyTo);
}

final class _WorkAsk extends _WorkerMsg implements Ask<_WorkerMsg, int> {
  final int value;

  const _WorkAsk(this.value);
}

sealed class _CoordinatorMsg {
  const _CoordinatorMsg();
}

final class _StartSendFanOut extends _CoordinatorMsg {
  final List<ActorRef<_WorkerMsg>> workers;
  final Completer<int> done;

  const _StartSendFanOut(this.workers, this.done);
}

final class _WorkerSendReply extends _CoordinatorMsg {
  final int result;

  const _WorkerSendReply(this.result);
}

final class _StartAskFanOut extends _CoordinatorMsg {
  final List<ActorRef<_WorkerMsg>> workers;
  final Completer<int> done;

  const _StartAskFanOut(this.workers, this.done);
}

// ============================================================================
// Benchmark runner for a specific actor count
// ============================================================================

Future<void> _runScaleBenchmark(
  ActorSystem system,
  int actorCount, {
  required bool isWarmup,
}) async {
  final rssBefore = ProcessInfo.currentRss;

  // 1. Measure Spawn
  final spawnSw = Stopwatch()..start();
  final workers = List<ActorRef<_WorkerMsg>>.generate(
    actorCount,
    (index) => system.spawn<_WorkerMsg>(
      'Worker_$index',
      (ctx) => Behavior((msg) {
        switch (msg) {
          case _WorkSend(:final value, :final replyTo):
            ctx.send(replyTo, _WorkerSendReply(value + 1));
          case _WorkAsk(:final value):
            ctx.envelope.reply(msg, value + 1);
        }
        return Behavior.same();
      }),
    ),
    growable: false,
  );
  spawnSw.stop();

  final rssAfterSpawn = ProcessInfo.currentRss;
  final rssDeltaBytes = rssAfterSpawn - rssBefore;
  final bytesPerActor = rssDeltaBytes > 0
      ? (rssDeltaBytes / actorCount).toStringAsFixed(0)
      : 'N/A';

  var pendingReplies = 0;
  var accumulatedSum = 0;
  Completer<int>? activeDone;

  final coordinator = system.spawn<_CoordinatorMsg>(
    'Coordinator_$actorCount',
    (ctx) => Behavior((msg) {
      switch (msg) {
        case _StartSendFanOut(:final workers, :final done):
          pendingReplies = workers.length;
          accumulatedSum = 0;
          activeDone = done;
          for (var i = 0; i < workers.length; i++) {
            ctx.send(workers[i], _WorkSend(i, ctx.self));
          }

        case _WorkerSendReply(:final result):
          accumulatedSum += result;
          pendingReplies--;
          if (pendingReplies == 0) {
            final done = activeDone;
            activeDone = null;
            if (done != null && !done.isCompleted) {
              done.complete(accumulatedSum);
            }
          }

        case _StartAskFanOut(:final workers, :final done):
          var remaining = workers.length;
          var sum = 0;
          for (var i = 0; i < workers.length; i++) {
            ctx.ask<_WorkerMsg, int>(
              workers[i],
              _WorkAsk(i),
              timeout: const Duration(seconds: 10),
              onDone: (res) {
                sum += res;
                remaining--;
                if (remaining == 0 && !done.isCompleted) {
                  done.complete(sum);
                }
              },
              onError: (err, st) {
                if (!done.isCompleted) {
                  done.completeError(err, st);
                }
              },
            );
          }
      }
      return Behavior.same();
    }),
  );

  // 2. Measure Concurrent Fan-Out / Fan-In (send)
  final sendTimes = List<int>.empty(growable: true);
  final cyclesToRun = isWarmup ? 1 : _cycles;

  for (var c = 0; c < cyclesToRun; c++) {
    final done = Completer<int>();
    final sw = Stopwatch()..start();
    system.send(coordinator, _StartSendFanOut(workers, done));
    final sum = await done.future;
    sw.stop();

    _verifyChecksum(sum, actorCount);
    sendTimes.add(sw.elapsedMicroseconds);
  }

  // 3. Measure Concurrent Fan-Out / Fan-In (ActorContext.ask)
  final askTimes = List<int>.empty(growable: true);
  for (var c = 0; c < cyclesToRun; c++) {
    final done = Completer<int>();
    final sw = Stopwatch()..start();
    system.send(coordinator, _StartAskFanOut(workers, done));
    final sum = await done.future;
    sw.stop();

    _verifyChecksum(sum, actorCount);
    askTimes.add(sw.elapsedMicroseconds);
  }

  // 4. Measure Stop
  final stopSw = Stopwatch()..start();
  system.stop(coordinator);
  for (var i = 0; i < workers.length; i++) {
    system.stop(workers[i]);
  }
  stopSw.stop();

  if (isWarmup) {
    return;
  }

  final avgSendUs = _avg(sendTimes);
  final avgAskUs = _avg(askTimes);

  print(
    'Spawn $actorCount actors:     ${_fmtDuration(spawnSw.elapsedMicroseconds, actorCount)}',
  );
  print(
    'Stop  $actorCount actors:     ${_fmtDuration(stopSw.elapsedMicroseconds, actorCount)}',
  );
  print(
    'RSS memory delta:        ${_fmtBytes(rssDeltaBytes)} (~$bytesPerActor B / actor)',
  );
  print(
    'Fan-Out/In (send):       ${_fmtDuration(avgSendUs, actorCount)}',
  );
  print(
    'Fan-Out/In (ctx.ask):    ${_fmtDuration(avgAskUs, actorCount)} '
    '(${(avgAskUs / avgSendUs).toStringAsFixed(2)}x vs send)',
  );
}

// ============================================================================
// Helpers
// ============================================================================

void _verifyChecksum(int actualSum, int n) {
  final expected = (n * (n + 1)) ~/ 2;
  if (actualSum != expected) {
    throw StateError('Checksum mismatch: expected $expected, got $actualSum');
  }
}

int _avg(List<int> values) => values.reduce((a, b) => a + b) ~/ values.length;

String _fmtDuration(int microseconds, int operations) {
  final ms = (microseconds / 1000).toStringAsFixed(2);
  final perOpNs = ((microseconds * 1000) / operations).toStringAsFixed(0);
  final kOpsPerSec = ((operations * 1000.0) / microseconds).toStringAsFixed(2);
  return '${ms.padLeft(7)} ms (${perOpNs.padLeft(5)} ns/op, ${kOpsPerSec.padLeft(7)} K op/sec)';
}

String _fmtBytes(int bytes) {
  if (bytes <= 0) return '0.00 MB';
  final mb = bytes / (1024 * 1024);
  return '${mb.toStringAsFixed(2)} MB';
}
```

Output:

```txt
=== Benchmark: Fan-Out / Fan-In (Scale & Memory) ===
Mode: JIT
Cycles per scale: 3

================================================================
Scale: 1000 concurrent actors
================================================================
Spawn 1000 actors:        7.54 ms ( 7538 ns/op,  132.66 K op/sec)
Stop  1000 actors:        1.02 ms ( 1020 ns/op,  980.39 K op/sec)
RSS memory delta:        0.00 MB (~N/A B / actor)
Fan-Out/In (send):          9.77 ms ( 9774 ns/op,  102.31 K op/sec)
Fan-Out/In (ctx.ask):      14.56 ms (14564 ns/op,   68.66 K op/sec) (1.49x vs send)

================================================================
Scale: 10000 concurrent actors
================================================================
Spawn 10000 actors:       22.33 ms ( 2233 ns/op,  447.75 K op/sec)
Stop  10000 actors:       29.62 ms ( 2962 ns/op,  337.62 K op/sec)
RSS memory delta:        0.30 MB (~31 B / actor)
Fan-Out/In (send):         28.62 ms ( 2862 ns/op,  349.39 K op/sec)
Fan-Out/In (ctx.ask):      35.76 ms ( 3576 ns/op,  279.63 K op/sec) (1.25x vs send)

================================================================
Scale: 50000 concurrent actors
================================================================
Spawn 50000 actors:       67.49 ms ( 1350 ns/op,  740.88 K op/sec)
Stop  50000 actors:       45.19 ms (  904 ns/op, 1106.44 K op/sec)
RSS memory delta:        17.22 MB (~361 B / actor)
Fan-Out/In (send):         86.08 ms ( 1722 ns/op,  580.85 K op/sec)
Fan-Out/In (ctx.ask):     270.96 ms ( 5419 ns/op,  184.53 K op/sec) (3.15x vs send)
```

### Request-Reply with `MessageEnvelope` and `ActorContext.ask``

This example demonstrates asynchronous request-reply communication between two functional actors (`airline_service` and `order_service`). Following the classical actor axioms, actors do not store mutable fields—instead, each message handler transforms incoming data and designates the next `Behavior` to process subsequent messages:

- **Typed Protocols & Location Transparency (`MessageEnvelope`):** Messages are modeled as `sealed` class hierarchies (`AirlineMsg` and `OrderMsg`) for exhaustive pattern matching. Request commands implement `IMessageEnvelope` and mix in `MessageEnvelope<AirlineMsg, SeatsAvailabilityReply>`, encapsulating reply routing (`replyTo`), correlation IDs, and response payloads in place so replies route seamlessly whether `airline_service` runs locally, in a separate isolate, or over a remote transport.
- **Zero-Actor Scoped Ask (`ctx.ask`):** Rather than manually tracking correlation maps, coupling `AirlineMsg` to `OrderMsg`, or spawning temporary child responder actors, `order_service` uses `ctx.ask` backed by the core `AskService`. Replies are correlated automatically and intercepted directly inside `ActorCell` before reaching `Behavior`, while each request's context (`orderId`, `flightNumber`) is safely captured in the mapper callbacks (`onDone` / `onError`) and piped back via `ctx.send(ctx.self, ...)` with built-in `Scheduler` timeouts and `DeathWatch` termination handling.
- **Behavior Designation (`become`):** Rather than mutating internal fields, each actor handles a message by transforming its parameters and returning a new `Behavior` instance (or `Behavior.same()` when no change is needed).

[example/request_reply.dart](https://github.com/mezoni/actor_runtime/blob/main/example/request_reply.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';

// 1. Message protocols.

sealed class AirlineMsg {}

final class CheckSeatsRequest extends AirlineMsg
    implements Ask<AirlineMsg, SeatsAvailabilityReply> {
  final String flightNumber;

  CheckSeatsRequest({required this.flightNumber});
}

final class SeatsAvailabilityReply {
  final bool available;

  const SeatsAvailabilityReply({required this.available});
}

sealed class OrderMsg {}

final class CreateOrder extends OrderMsg {
  final String orderId;
  final String flightNumber;

  CreateOrder({required this.orderId, required this.flightNumber});
}

final class _OrderChecked extends OrderMsg {
  final String orderId;
  final String flightNumber;
  final bool available;

  _OrderChecked({
    required this.orderId,
    required this.flightNumber,
    required this.available,
  });
}

final class _OrderCheckFailed extends OrderMsg {
  final String orderId;
  final String flightNumber;
  final Object error;

  _OrderCheckFailed({
    required this.orderId,
    required this.flightNumber,
    required this.error,
  });
}

// 2. Functional behaviors.

Behavior<AirlineMsg> airlineBehavior(
  ActorContext<AirlineMsg> ctx,
  Map<String, int> seatsByFlight,
) {
  final logger = ctx.logger;
  return Behavior((msg) {
    final env = ctx.envelope;
    switch (msg) {
      case CheckSeatsRequest(:final flightNumber):
        final seats = seatsByFlight[flightNumber] ?? 0;
        final available = seats > 0;
        logger.logInfo(
          'Airline',
          'Flight $flightNumber: seats=$seats -> available=$available',
        );

        env.reply(msg, SeatsAvailabilityReply(available: available));

        if (available) {
          final updatedSeats = Map<String, int>.of(seatsByFlight)
            ..[flightNumber] = seats - 1;
          return airlineBehavior(ctx, updatedSeats);
        }
        return Behavior.same();
    }
  });
}

/// Order service behavior delegating seat checks via `ctx.ask` without
/// manual `correlationId` or in-flight tracking maps.
Behavior<OrderMsg> orderServiceBehavior(
  ActorContext<OrderMsg> ctx, {
  required ActorRef<AirlineMsg> airline,
}) {
  final logger = ctx.logger;
  return Behavior((msg) {
    switch (msg) {
      case CreateOrder(:final orderId, :final flightNumber):
        logger.logInfo(
          'Orders',
          'Checking flight $flightNumber for $orderId...',
        );

        ctx.ask(
          airline,
          CheckSeatsRequest(flightNumber: flightNumber),
          timeout: const Duration(seconds: 2),
          onDone: (reply) => ctx.send(
            ctx.self,
            _OrderChecked(
              orderId: orderId,
              flightNumber: flightNumber,
              available: reply.available,
            ),
          ),
          onError: (error, _) => ctx.send(
            ctx.self,
            _OrderCheckFailed(
              orderId: orderId,
              flightNumber: flightNumber,
              error: error,
            ),
          ),
        );
        return Behavior.same();

      case _OrderChecked(:final orderId, :final flightNumber, :final available):
        final status = available ? 'CONFIRMED' : 'REJECTED (no seats)';
        logger.logInfo(
          'Orders',
          'Order $orderId for $flightNumber -> $status',
        );
        return Behavior.same();

      case _OrderCheckFailed(:final orderId, :final flightNumber, :final error):
        logger.logInfo(
          'Orders',
          'Order $orderId for $flightNumber -> FAILED ($error)',
        );
        return Behavior.same();
    }
  });
}

/// Demonstrates the Request-Reply pattern using [MessageEnvelope] and
/// [ActorContext.ask] between two functional actors.
Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);

  final airline = system.spawn<AirlineMsg>(
    'airline_service',
    (ctx) => airlineBehavior(ctx, {'SU-100': 1, 'SU-200': 0}),
  );

  final orders = system.spawn<OrderMsg>(
    'order_service',
    (ctx) => orderServiceBehavior(ctx, airline: airline),
  );

  system.send(orders, CreateOrder(orderId: 'abc-123', flightNumber: 'SU-100'));
  system.send(orders, CreateOrder(orderId: 'def-456', flightNumber: 'SU-100'));
  system.send(orders, CreateOrder(orderId: 'xyz-789', flightNumber: 'SU-200'));

  await Future<void>.delayed(const Duration(milliseconds: 500));
  system.terminateAll();
}
```

Output:

```txt
[Orders] Checking flight SU-100 for abc-123...
[Orders] Checking flight SU-100 for def-456...
[Orders] Checking flight SU-200 for xyz-789...
[Airline] Flight SU-100: seats=1 -> available=true
[Airline] Flight SU-100: seats=0 -> available=false
[Airline] Flight SU-200: seats=0 -> available=false
[Orders] Order abc-123 for SU-100 -> CONFIRMED
[Orders] Order def-456 for SU-100 -> REJECTED (no seats)
[Orders] Order xyz-789 for SU-200 -> REJECTED (no seats)
[System][Termination] Actor airline_service<NIL, 0> terminated (ForcefullyStopped(manual)).
[System][Termination] Actor order_service<NIL, 1> terminated (ForcefullyStopped(manual)).
```

### Request-Reply Performance Benchmark (`Ping-Pong` vs `ActorContext.ask` vs `system.ask`)

This benchmark measures the runtime overhead of three request-reply strategies across multi-cycle workloads using a monotonic `Stopwatch`:

- **Raw Mailbox Baseline (`Ping-Pong`):** Measures pure actor-to-actor message passing (`send` -> `send`) with an explicit `replyTo` reference and zero correlation, timer, or `DeathWatch` bookkeeping.
- **In-Cell Correlated Ask (`ActorContext.ask`):** Evaluates the zero-actor request-reply path inside `AskService`, where `MessageEnvelope` carries the `correlationId` and response payload directly back to the caller's mailbox for immediate interception by `ActorCell`—achieving near-baseline throughput without spawning temporary responder actors.
- **External Boundary Ask (`system.ask`):** Contrasts actor-to-actor correlation against non-actor callers at the system boundary, which spawn a short-lived temporary responder actor per request to bridge external callback execution with the asynchronous actor runtime.

[example/ask_benchmark.dart](https://github.com/mezoni/actor_runtime/blob/main/example/ask_benchmark.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';

const int _warmupIterations = 2000;
const int _cycles = 5;
const int _requestsPerCycle = 10000;

Future<void> main() async {
  print('=== Benchmark: Ping-Pong vs ActorContext.ask vs system.ask ===');
  print('Cycles: $_cycles x $_requestsPerCycle requests\n');

  final system = ActorSystem();

  // 1. Warmup JIT
  await _runPingPong(system, _warmupIterations);
  await _runActorAsk(system, _warmupIterations);
  await _runExternalAsk(system, _warmupIterations);

  // 2. Measure 5 cycles x 1000 requests
  final pingPongTimes = <int>[];
  final actorAskTimes = <int>[];
  final externalAskTimes = <int>[];

  for (var cycle = 1; cycle <= _cycles; cycle++) {
    final ppUs = await _runPingPong(system, _requestsPerCycle);
    final aaUs = await _runActorAsk(system, _requestsPerCycle);
    final eaUs = await _runExternalAsk(system, _requestsPerCycle);

    pingPongTimes.add(ppUs);
    actorAskTimes.add(aaUs);
    externalAskTimes.add(eaUs);

    print(
      'Cycle $cycle:\n'
      '  Ping-Pong:              ${_fmt(ppUs)}\n'
      '  ActorContext.ask:       ${_fmt(aaUs)}\n'
      '  system.ask (tempActor): ${_fmt(eaUs)}',
    );
  }

  print('\n--- Summary (Average over $_cycles cycles) ---');
  final avgPp = _avg(pingPongTimes);
  final avgAa = _avg(actorAskTimes);
  final avgEa = _avg(externalAskTimes);

  print('Ping-Pong (send):            ${_fmt(avgPp)} (1.00x baseline)');
  print(
    'ActorContext.ask (in-cell):  ${_fmt(avgAa)} '
    '(${(avgAa / avgPp).toStringAsFixed(2)}x vs ping-pong)',
  );
  print(
    'system.ask (tempActor):      ${_fmt(avgEa)} '
    '(${(avgEa / avgAa).toStringAsFixed(2)}x slower than ActorContext.ask)',
  );

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}

// ============================================================================
// 1. Two actors with pure Ping-Pong (send / send)
// ============================================================================

sealed class _PingPongMsg {
  const _PingPongMsg();
}

final class _PingTime extends _PingPongMsg {
  final ActorRef<_PingPongMsg> replyTo;

  _PingTime(this.replyTo);
}

final class _PongTime extends _PingPongMsg {
  final Duration now;

  _PongTime(this.now);
}

final class _StartPingPong extends _PingPongMsg {}

Future<int> _runPingPong(ActorSystem system, int count) async {
  final done = Completer<void>();

  final responder = system.spawn<_PingPongMsg>(
    'PpResponder',
    (ctx) => Behavior((msg) {
      if (msg is _PingTime) {
        ctx.send(msg.replyTo, _PongTime(ctx.system.scheduler.now));
      }
      return Behavior.same();
    }),
  );

  var remaining = count;
  late final ActorRef<_PingPongMsg> initiator;
  initiator = system.spawn<_PingPongMsg>(
    'PpInitiator',
    (ctx) => Behavior((msg) {
      switch (msg) {
        case _StartPingPong():
          ctx.send(responder, _PingTime(initiator));
        case _PongTime():
          remaining--;
          if (remaining > 0) {
            ctx.send(responder, _PingTime(initiator));
          } else if (!done.isCompleted) {
            done.complete();
          }
        case _PingTime():
          break;
      }
      return Behavior.same();
    }),
  );

  final sw = Stopwatch()..start();
  system.send(initiator, _StartPingPong());
  await done.future;
  sw.stop();

  system.stop(initiator);
  system.stop(responder);
  return sw.elapsedMicroseconds;
}

// ============================================================================
// 2. Two actors with ActorContext.ask (in-mailbox correlation, no tempActor)
// ============================================================================

sealed class _TimeAskMsg {}

final class _AskTimeReq extends _TimeAskMsg
    implements Ask<_TimeAskMsg, Duration> {}

sealed class _CallerMsg {}

final class _StartActorAsk extends _CallerMsg {}

Future<int> _runActorAsk(ActorSystem system, int count) async {
  final done = Completer<void>();

  final responder = system.spawn<_TimeAskMsg>(
    'AskResponder',
    (ctx) => Behavior((msg) {
      if (msg is _AskTimeReq) {
        final env = ctx.envelope;
        env.reply(msg, ctx.scheduler.now);
      }

      return Behavior.same();
    }),
  );

  var remaining = count;
  final initiator = system.spawn<_CallerMsg>(
    'AskInitiator',
    (ctx) => Behavior((msg) {
      if (msg is _StartActorAsk) {
        void sendNext() {
          ctx.ask<_TimeAskMsg, Duration>(
            responder,
            _AskTimeReq(),
            timeout: const Duration(seconds: 5),
            onDone: (_) {
              remaining--;
              if (remaining > 0) {
                sendNext();
              } else if (!done.isCompleted) {
                done.complete();
              }
            },
            onError: (err, st) {
              if (!done.isCompleted) done.completeError(err, st);
            },
          );
        }

        sendNext();
      }
      return Behavior.same();
    }),
  );

  final sw = Stopwatch()..start();
  system.send(initiator, _StartActorAsk());
  await done.future;
  sw.stop();

  system.stop(initiator);
  system.stop(responder);
  return sw.elapsedMicroseconds;
}

// ============================================================================
// 3. External system.ask (spawns tempActor per request)
// ============================================================================

Future<int> _runExternalAsk(ActorSystem system, int count) async {
  final done = Completer<void>();

  final responder = system.spawn<_TimeAskMsg>(
    'ExtAskResponder',
    (ctx) => Behavior((msg) {
      if (msg is _AskTimeReq) {
        final env = ctx.envelope;
        env.reply(msg, ctx.scheduler.now);
      }
      return Behavior.same();
    }),
  );

  var remaining = count;
  void sendNext() {
    system.ask<_TimeAskMsg, Duration>(
      responder,
      _AskTimeReq(),
      timeout: const Duration(seconds: 5),
      onDone: (_) {
        remaining--;
        if (remaining > 0) {
          sendNext();
        } else if (!done.isCompleted) {
          done.complete();
        }
      },
      onError: (err, st) {
        if (!done.isCompleted) done.completeError(err, st);
      },
    );
  }

  final sw = Stopwatch()..start();
  sendNext();
  await done.future;
  sw.stop();

  system.stop(responder);
  return sw.elapsedMicroseconds;
}

// ============================================================================
// Formatting helpers
// ============================================================================

int _avg(List<int> values) => values.reduce((a, b) => a + b) ~/ values.length;

String _fmt(int microseconds) {
  final ms = (microseconds / 1000).toStringAsFixed(2);
  final perOpNs =
      ((microseconds * 1000) / _requestsPerCycle).toStringAsFixed(0);
  final kOpsPerSec =
      ((_requestsPerCycle * 1000.0) / microseconds).toStringAsFixed(2);
  return '${ms.padLeft(6)} ms (${perOpNs.padLeft(5)} ns/op, ${kOpsPerSec.padLeft(6)} K op/sec)';
}
```

Output:

```txt
=== Benchmark: Ping-Pong vs ActorContext.ask vs system.ask ===
Cycles: 5 x 10000 requests

Cycle 1:
  Ping-Pong:               22.12 ms ( 2212 ns/op, 452.14 K op/sec)
  ActorContext.ask:        44.28 ms ( 4429 ns/op, 225.81 K op/sec)
  system.ask (tempActor):  83.11 ms ( 8311 ns/op, 120.33 K op/sec)
Cycle 2:
  Ping-Pong:               10.68 ms ( 1068 ns/op, 936.59 K op/sec)
  ActorContext.ask:        18.33 ms ( 1833 ns/op, 545.43 K op/sec)
  system.ask (tempActor):  35.56 ms ( 3556 ns/op, 281.21 K op/sec)
Cycle 3:
  Ping-Pong:               10.42 ms ( 1042 ns/op, 959.69 K op/sec)
  ActorContext.ask:        18.33 ms ( 1833 ns/op, 545.64 K op/sec)
  system.ask (tempActor):  35.18 ms ( 3518 ns/op, 284.24 K op/sec)
Cycle 4:
  Ping-Pong:                9.28 ms (  928 ns/op, 1077.24 K op/sec)
  ActorContext.ask:        17.96 ms ( 1796 ns/op, 556.67 K op/sec)
  system.ask (tempActor):  32.43 ms ( 3243 ns/op, 308.34 K op/sec)
Cycle 5:
  Ping-Pong:               10.05 ms ( 1005 ns/op, 994.63 K op/sec)
  ActorContext.ask:        16.77 ms ( 1677 ns/op, 596.48 K op/sec)
  system.ask (tempActor):  32.27 ms ( 3227 ns/op, 309.85 K op/sec)

--- Summary (Average over 5 cycles) ---
Ping-Pong (send):             12.51 ms ( 1251 ns/op, 799.36 K op/sec) (1.00x baseline)
ActorContext.ask (in-cell):   23.14 ms ( 2314 ns/op, 432.25 K op/sec) (1.85x vs ping-pong)
system.ask (tempActor):       43.71 ms ( 4371 ns/op, 228.78 K op/sec) (1.89x slower than ActorContext.ask)
```

### Concurrent Task Coordination (`TaskCoordinator`)

This example demonstrates how `TaskCoordinator` eliminates race conditions, stale responses, duplicate executions, and unbounded queue growth across asynchronous workflows without boilerplate message classes or manual boolean locks—backed by single-threaded actor mailbox serialization and strict internal state transitions:

- **Switch Latest & Debounce (`TaskCoordinatorStrategy.switchLatest()`):** Models a live search workflow (`"da"` -> `"dart"` -> `"da"`) where rapid inputs reset a deterministic `Scheduler` debounce window, abort in-flight work via `AbortController`, and advance an internal generation counter so slow, out-of-order responses (`#1 "da"`) are discarded automatically without overwriting newer UI state.
- **Async Mutex / Double-Submit Guard (`TaskCoordinatorStrategy.drop()`):** Prevents duplicate execution while an asynchronous operation is in flight—ignoring repeated taps (`onDropped`) until the active `Future` settles, regardless of how long the network call takes.
- **Bounded Sequential Execution (`TaskCoordinatorStrategy.enqueue(...)`):** Buffers concurrent triggers in a bounded FIFO queue governed by an explicit `TaskOverflowPolicy` (`TaskOverflowPolicy.dropNew` in this walkthrough), executing accepted tasks strictly in order while discarding excess bursts (`step-4`) via `onDropped` once `bufferCapacity` is reached.

[example/task_coordinator.dart](https://github.com/mezoni/actor_runtime/blob/main/example/task_coordinator.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/task_coordinator.dart';

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);

  await _runSearchSwitchLatest(system);
  await _runPaymentDropMutex(system);
  await _runSequentialEnqueue(system);

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}

// ============================================================================
// 1. switchLatest: Debounced search + cancellation of stale responses
// ============================================================================

Future<void> _runSearchSwitchLatest(ActorSystem system) async {
  print('--- 1. TaskCoordinatorStrategy.switchLatest (Search) ---');

  final search =
      system.spawnTaskCoordinator<(String query, int delayMs), List<String>>(
    'SearchCoordinator',
    strategy: const TaskCoordinatorStrategy.switchLatest(),
    debounce: const Duration(milliseconds: 50),
    task: (req, signal) async {
      final (query, delayMs) = req;
      print('  [API] Request ("$query") started (takes ${delayMs}ms)');
      await Future<void>.delayed(Duration(milliseconds: delayMs));

      if (signal.isAborted) {
        print('  [API] Request ("$query") finished late, already aborted');
      } else {
        print('  [API] Request ("$query") completed');
      }
      return ['${query}_1', '${query}_2'];
    },
    onDone: (results, req) {
      final (query, _) = req;
      print('  [UI] Screen updated for "$query": $results');
    },
  );

  void sendEvent(String text, [int apiDelayMs = 40]) {
    print('[User] Types "$text"');
    search.trigger((text, apiDelayMs));
  }

  sendEvent('d');
  await Future<void>.delayed(Duration(milliseconds: 20));
  // simulate a slow network response
  sendEvent('dat', 250);
  await Future<void>.delayed(Duration(milliseconds: 100));
  sendEvent('dar');
  await Future<void>.delayed(Duration(milliseconds: 125));
  sendEvent('dart');
  await Future<void>.delayed(Duration(milliseconds: 250));
  sendEvent('da');

  await Future<void>.delayed(const Duration(milliseconds: 450));
  search.stop();
}

// ============================================================================
// 2. drop: Double-submit protection (async mutex while payment is in flight)
// ============================================================================

Future<void> _runPaymentDropMutex(ActorSystem system) async {
  print('\n--- 2. TaskCoordinatorStrategy.drop (Payment Mutex) ---');

  final done = Completer<void>();
  var gatewayCalls = 0;

  final payment = system.spawnTaskCoordinator<String, String>(
    'PaymentCoordinator',
    strategy: TaskCoordinatorStrategy.drop(),
    task: (orderId, _) async {
      final callId = ++gatewayCalls;
      print('  [Gateway] Call #$callId charging $orderId (takes 150ms)...');
      await Future<void>.delayed(const Duration(milliseconds: 150));
      print('  [Gateway] Call #$callId finished');
      return 'RECEIPT-$orderId';
    },
    onDone: (receipt, orderId) {
      print(
          '  [UI] Payment succeeded for $orderId -> $receipt (unlocking button)');
      if (!done.isCompleted) done.complete();
    },
    onDropped: (orderId) {
      print('  [UI] Tap ignored for $orderId (payment already in progress)');
    },
  );

  print('[User] Taps "Pay" (tap #1)');
  payment.trigger('ORDER-42');

  await Future<void>.delayed(const Duration(milliseconds: 30));
  print('[User] Taps "Pay" again while loading (tap #2)');
  payment.trigger('ORDER-42');

  await Future<void>.delayed(const Duration(milliseconds: 30));
  print('[User] Taps "Pay" third time while loading (tap #3)');
  payment.trigger('ORDER-42');

  await done.future;

  // Next tap after completion goes through normally
  final secondDone = Completer<void>();
  final nextPayment = system.spawnTaskCoordinator<String, String>(
    'NextPaymentCoordinator',
    strategy: TaskCoordinatorStrategy.drop(),
    task: (orderId, _) async {
      print('  [Gateway] Charging $orderId (takes 40ms)...');
      await Future<void>.delayed(const Duration(milliseconds: 40));
      return 'RECEIPT-$orderId';
    },
    onDone: (receipt, orderId) {
      print('  [UI] Payment succeeded for $orderId -> $receipt');
      if (!secondDone.isCompleted) secondDone.complete();
    },
  );

  print('[User] Taps "Pay" for new order ORDER-43');
  nextPayment.trigger('ORDER-43');
  await secondDone.future;

  await Future<void>.delayed(Duration(milliseconds: 200));
  payment.stop();
  nextPayment.stop();
}

// ============================================================================
// 3. enqueue: Bounded FIFO sequential execution with overflow handling
// ============================================================================

Future<void> _runSequentialEnqueue(ActorSystem system) async {
  print(
      '\n--- 3. TaskCoordinatorStrategy.enqueue (Bounded Queue + dropNew) ---');

  final done = Completer<void>();

  final syncQueue =
      system.spawnTaskCoordinator<(String name, int delayMs), String>(
    'SyncCoordinator',
    strategy: TaskCoordinatorStrategy.enqueue(
      bufferCapacity: 2,
      overflowPolicy: TaskOverflowPolicy.dropNew,
    ),
    task: (step, _) async {
      final (name, delayMs) = step;
      print('  [Worker] Started "$name" (takes ${delayMs}ms)');
      await Future<void>.delayed(Duration(milliseconds: delayMs));
      print('  [Worker] Finished "$name"');
      return 'synced($name)';
    },
    onDone: (status, step) {
      final (name, _) = step;
      print('  [UI] Confirmed "$name" -> $status');
      if (name == 'step-3' && !done.isCompleted) {
        done.complete();
      }
    },
    onDropped: (step) {
      final (name, _) = step;
      print('  [Queue] Dropped "$name" (buffer capacity 2 exceeded)');
    },
  );

  print('[App] Enqueues "step-1", "step-2", "step-3", "step-4" (capacity=2)');
  syncQueue.trigger(('step-1', 120)); // starts immediately
  syncQueue.trigger(('step-2', 30)); // queued [1/2]
  syncQueue.trigger(('step-3', 30)); // queued [2/2]
  syncQueue.trigger(('step-4', 30)); // overflow -> dropped via onDropped

  await done.future;

  await Future<void>.delayed(Duration(milliseconds: 200));
  syncQueue.stop();
}

typedef Item = ({String name, int ms});

Future<void> processItem(Item item) async {
  print('Start: ${item.name} (${item.ms} ms)');
  await Future<void>.delayed(Duration(milliseconds: item.ms));
  print('Done: ${item.name} (${item.ms} ms)');
}
```

Output:

```txt
--- 1. TaskCoordinatorStrategy.switchLatest (Search) ---
[User] Types "d"
[User] Types "dat"
  [API] Request ("dat") started (takes 250ms)
[User] Types "dar"
  [API] Request ("dar") started (takes 40ms)
  [API] Request ("dar") completed
  [UI] Screen updated for "dar": [dar_1, dar_2]
[User] Types "dart"
  [API] Request ("dart") started (takes 40ms)
  [API] Request ("dat") finished late, already aborted
  [API] Request ("dart") completed
  [UI] Screen updated for "dart": [dart_1, dart_2]
[User] Types "da"
  [API] Request ("da") started (takes 40ms)
  [API] Request ("da") completed
  [UI] Screen updated for "da": [da_1, da_2]
[System][Termination] Actor SearchCoordinator<NIL, 0> terminated (ForcefullyStopped(manual)).

--- 2. TaskCoordinatorStrategy.drop (Payment Mutex) ---
[User] Taps "Pay" (tap #1)
  [Gateway] Call #1 charging ORDER-42 (takes 150ms)...
[User] Taps "Pay" again while loading (tap #2)
  [UI] Tap ignored for ORDER-42 (payment already in progress)
[User] Taps "Pay" third time while loading (tap #3)
  [UI] Tap ignored for ORDER-42 (payment already in progress)
  [Gateway] Call #1 finished
  [UI] Payment succeeded for ORDER-42 -> RECEIPT-ORDER-42 (unlocking button)
[User] Taps "Pay" for new order ORDER-43
  [Gateway] Charging ORDER-43 (takes 40ms)...
  [UI] Payment succeeded for ORDER-43 -> RECEIPT-ORDER-43
[System][Termination] Actor PaymentCoordinator<NIL, 1> terminated (ForcefullyStopped(manual)).
[System][Termination] Actor NextPaymentCoordinator<NIL, 2> terminated (ForcefullyStopped(manual)).

--- 3. TaskCoordinatorStrategy.enqueue (Bounded Queue + dropNew) ---
[App] Enqueues "step-1", "step-2", "step-3", "step-4" (capacity=2)
  [Worker] Started "step-1" (takes 120ms)
  [Queue] Dropped "step-4" (buffer capacity 2 exceeded)
  [Worker] Finished "step-1"
  [UI] Confirmed "step-1" -> synced(step-1)
  [Worker] Started "step-2" (takes 30ms)
  [Worker] Finished "step-2"
  [UI] Confirmed "step-2" -> synced(step-2)
  [Worker] Started "step-3" (takes 30ms)
  [Worker] Finished "step-3"
  [UI] Confirmed "step-3" -> synced(step-3)
[System][Termination] Actor SyncCoordinator<NIL, 3> terminated (ForcefullyStopped(manual)).
```

### Cancellable Async Invocations with `Invoke` and `AbortController`

This example demonstrates running cancellable asynchronous operations inside a functional actor (`loader`) without blocking its mailbox or leaking in-flight tasks when deadlines expire or the actor stops:

- **Cooperative Cancellation & Actor Lifecycle (`AbortController` & `ctx.onStop`):** A single `AbortController` is created during actor setup and wired to `ctx.onStop(actorAbort.abort)`. Every `Invoke` receives `actorAbort.signal`, ensuring all in-flight asynchronous operations are immediately aborted if the actor terminates before completion.
- **Per-Invocation Deadlines & Result Piping (`Invoke`):** Rather than manually managing `Timer` instances, tracking abort flags, or guarding against late completions, each `LoadProfile` command delegates execution to `Invoke<String, String>` backed by `ctx.scheduler.schedule`. `Invoke` propagates an inner `AbortSignal` into `_fetch` and pipes the result back to the actor's mailbox via `ctx.send(ctx.self, ...)` across `onDone`, `onError`, and `onTimeout` (aborting the inner signal with a `TimeoutException` when `timeout` expires).
- **Single-Result Guarantee:** Once an invocation completes, fails, times out, or is aborted by its parent signal, all remaining timers and signal listeners are cleaned up automatically and any late completion is suppressed.

[example/invoke.dart](https://github.com/mezoni/actor_runtime/blob/main/example/invoke.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/extensions/invoke.dart';

// 1. Sealed message protocol.
sealed class ProfileMsg {}

final class LoadProfile extends ProfileMsg {
  final String userId;
  final Duration latency;
  final Duration? timeout;
  final bool throwError;

  LoadProfile(
    this.userId, {
    required this.latency,
    this.timeout,
    this.throwError = false,
  });
}

final class _ProfileLoaded extends ProfileMsg {
  final String data;
  _ProfileLoaded(this.data);
}

final class _ProfileTimedOut extends ProfileMsg {
  final String userId;
  _ProfileTimedOut(this.userId);
}

final class _ProfileFailed extends ProfileMsg {
  final Object error;
  _ProfileFailed(this.error);
}

// 2. Simulated async network call supporting AbortSignal and simulated errors.
Future<String> _fetch(
  String url,
  AbortSignal signal,
  String userId, {
  required Duration latency,
  bool throwError = false,
}) {
  final completer = Completer<String>();
  final timer = Timer(latency, () {
    if (completer.isCompleted) {
      return;
    }
    if (throwError) {
      completer.completeError(
        StateError('HTTP 500 while fetching "$userId" from $url'),
        StackTrace.current,
      );
    } else {
      completer.complete('Profile($userId) from $url');
    }
  });

  signal.listen((reason) {
    timer.cancel();
    print('[_fetch] Aborted request for "$userId" -> $reason');
    if (!completer.isCompleted) {
      completer.completeError(reason, StackTrace.current);
    }
  });

  return completer.future;
}

// 3. Actor behavior using Invoke + AbortController + ctx.onStop.
Behavior<ProfileMsg> profileLoaderBehavior(ActorContext<ProfileMsg> ctx) {
  final actorAbort = AbortController();
  ctx.onStop(actorAbort.abort);
  final logger = ctx.logger;
  return Behavior((msg) {
    switch (msg) {
      case LoadProfile(
          :final userId,
          :final latency,
          :final timeout,
          :final throwError,
        ):
        logger.logInfo(
          'Loader',
          'Starting fetch for "$userId"...',
        );

        Invoke<String, String>(
          name: 'fetch:$userId',
          arg: userId,
          signal: actorAbort.signal,
          timeout: timeout,
          schedule: ctx.scheduler.schedule,
          fn: (signal, id) => _fetch(
            'https://example.com',
            signal,
            id,
            latency: latency,
            throwError: throwError,
          ),
          onDone: (data) => ctx.send(ctx.self, _ProfileLoaded(data)),
          onTimeout: () => ctx.send(ctx.self, _ProfileTimedOut(userId)),
          onError: (err, _) => ctx.send(ctx.self, _ProfileFailed(err)),
        );
        return Behavior.same();

      case _ProfileLoaded(:final data):
        logger.logInfo('Loader', 'Success -> $data');
        return Behavior.same();

      case _ProfileTimedOut(:final userId):
        logger.logInfo('Loader', 'Timeout for "$userId"');
        return Behavior.same();

      case _ProfileFailed(:final error):
        logger.logInfo('Loader', 'Failed -> $error');
        return Behavior.same();
    }
  });
}

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);
  final loader = system.spawn<ProfileMsg>('loader', profileLoaderBehavior);

  // 1. Fast request -> completes normally via onDone.
  system.send(
    loader,
    LoadProfile(
      'user_1',
      latency: const Duration(milliseconds: 30),
      timeout: const Duration(milliseconds: 150),
    ),
  );
  await Future<void>.delayed(const Duration(milliseconds: 60));

  // 2. Simulated failure -> triggers onError.
  system.send(
    loader,
    LoadProfile(
      'user_2',
      latency: const Duration(milliseconds: 30),
      throwError: true,
    ),
  );
  await Future<void>.delayed(const Duration(milliseconds: 60));

  // 3. Slow request -> aborts on 50ms timeout and triggers onTimeout.
  system.send(
    loader,
    LoadProfile(
      'user_3',
      latency: const Duration(milliseconds: 200),
      timeout: const Duration(milliseconds: 50),
    ),
  );
  await Future<void>.delayed(const Duration(milliseconds: 80));

  // 4. In-flight request aborted when actor stops (via ctx.onStop).
  system.send(
    loader,
    LoadProfile(
      'user_4',
      latency: const Duration(milliseconds: 300),
    ),
  );
  await Future<void>.delayed(const Duration(milliseconds: 30));
  system.stop(loader);

  await Future<void>.delayed(const Duration(milliseconds: 100));
  system.terminateAll();
}
```

Output:

```txt
[Loader] Starting fetch for "user_1"...
[Loader] Success -> Profile(user_1) from https://example.com
[Loader] Starting fetch for "user_2"...
[Loader] Failed -> Bad state: HTTP 500 while fetching "user_2" from https://example.com
[Loader] Starting fetch for "user_3"...
[_fetch] Aborted request for "user_3" -> TimeoutException after 0:00:00.050000: Invocation "fetch:user_3" timed out
[Loader] Timeout for "user_3"
[Loader] Starting fetch for "user_4"...
[System][Termination] Actor loader<NIL, 0> terminated (ForcefullyStopped(manual)).
[_fetch] Aborted request for "user_4" -> AbortException
```

### Multi-Phase Functional Actor with `BehaviorState` and `ActorContext.onStop`

This example demonstrates modeling a multi-phase connection lifecycle (`disconnected` -> `connecting` -> `authenticated`) using pure state functions, an actor-scoped termination hook, and an external state tracker without heavy FSM boilerplate:

- **Explicit State Functions & Sealed Protocols:** Messages are modeled as a `sealed` class hierarchy (`SessionMsg`), while each phase (`disconnectedState`, `connectingState`, `authenticatedState`) is a standalone function returning a `Behavior<SessionMsg>` so invalid commands for the current phase naturally resolve to `Behavior.unhandled()`.
- **State-Scoped Cleanup (`BehaviorState`):** Rather than coupling exit hooks to core `Behavior` transitions, a lightweight `BehaviorState<SessionPhase>` tracks the active phase and executes state-scoped `onExit` cleanup callbacks (such as cancelling the inactivity timer when leaving `authenticatedState`).
- **Actor-Scoped Termination & Child Workers (`ctx.onStop` & `ctx.spawn`):** During setup (`createSessionBehavior`), `fsm.dispose` is bound once to `ctx.onStop(...)` so active state resources are cleaned up if the actor stops abruptly, while authentication runs inside an ephemeral child worker (`auth_worker`).

[example/session_functional.dart](https://github.com/mezoni/actor_runtime/blob/main/example/session_functional.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/behavior_state.dart';

// 1. Sealed message protocol & logical phase marker.
sealed class SessionMsg {}

final class Connect extends SessionMsg {
  final String token;
  Connect(this.token);
}

final class _AuthSucceeded extends SessionMsg {
  final String userId;
  _AuthSucceeded(this.userId);
}

final class _AuthFailed extends SessionMsg {
  final String reason;
  _AuthFailed(this.reason);
}

final class SendCommand extends SessionMsg {
  final String payload;
  final ActorRef<String> replyTo;
  SendCommand(this.payload, {required this.replyTo});
}

final class _InactivityTimeout extends SessionMsg {}

final class Disconnect extends SessionMsg {}

enum SessionPhase { disconnected, connecting, authenticated }

// 2. Functional states & setup.

/// Entry setup function: initializes [BehaviorState], binds disposal to
/// [ActorContext.onStop], and returns the initial behavior.
Behavior<SessionMsg> createSessionBehavior(ActorContext<SessionMsg> ctx) {
  final fsm = BehaviorState(
    SessionPhase.disconnected,
    onExit: () => ctx.logger.logInfo(
      'Session',
      'Leaving disconnected state.',
    ),
  );

  ctx.onStop(() {
    final lastPhase = fsm.state;
    fsm.dispose();
    ctx.logger.logInfo(
      'Session',
      'Closed in phase: ${lastPhase.name}.',
    );
  });

  return disconnectedState(ctx, fsm);
}

/// State 1: Disconnected — only accepts [Connect] or [Disconnect].
Behavior<SessionMsg> disconnectedState(
  ActorContext<SessionMsg> ctx,
  BehaviorState<SessionPhase> fsm,
) {
  return Behavior((msg) {
    switch (msg) {
      case Connect(:final token):
        ctx.logger.logInfo(
          'Session',
          'Connecting with token "$token"...',
        );

        final authWorker = ctx.spawn<String>('auth_worker', (workerCtx) {
          return Behavior((t) {
            if (t == 'secret_token') {
              ctx.send(ctx.self, _AuthSucceeded('user_42'));
            } else {
              ctx.send(ctx.self, _AuthFailed('invalid token'));
            }
            return Behavior.stopped();
          });
        });

        ctx.send(authWorker, token);
        fsm.switchState(
          SessionPhase.connecting,
          onExit: () => ctx.logger.logInfo(
            'Session',
            'Leaving connecting state.',
          ),
        );
        return connectingState(ctx, fsm);

      case Disconnect():
        return Behavior.stopped();

      default:
        return Behavior.unhandled();
    }
  });
}

/// State 2: Connecting — waits for [_AuthSucceeded] or [_AuthFailed].
Behavior<SessionMsg> connectingState(
  ActorContext<SessionMsg> ctx,
  BehaviorState<SessionPhase> fsm,
) {
  final logger = ctx.logger;
  return Behavior((msg) {
    switch (msg) {
      case _AuthSucceeded(:final userId):
        logger.logInfo(
          'Session',
          'Authenticated as $userId.',
        );
        return authenticatedState(ctx, fsm, userId: userId);

      case _AuthFailed(:final reason):
        ctx.logger.logInfo(
          'Session',
          'Auth failed ($reason). Returning to disconnected.',
        );
        fsm.switchState(
          SessionPhase.disconnected,
          onExit: () => ctx.logger.logInfo(
            'Session',
            'Leaving disconnected state.',
          ),
        );
        return disconnectedState(ctx, fsm);

      case Disconnect():
        return Behavior.stopped();

      default:
        return Behavior.unhandled();
    }
  });
}

/// State 3: Authenticated — handles commands and manages an inactivity timer.
Behavior<SessionMsg> authenticatedState(
  ActorContext<SessionMsg> ctx,
  BehaviorState<SessionPhase> fsm, {
  required String userId,
}) {
  var commandCount = 0;

  Timer startIdleTimer() => ctx.scheduleSelf(
        _InactivityTimeout(),
        const Duration(milliseconds: 120),
      );

  var idleTimer = startIdleTimer();

  fsm.switchState(
    SessionPhase.authenticated,
    onExit: () {
      idleTimer.cancel();
      ctx.logger.logInfo(
        'Session',
        'Cancelled idle timer for $userId.',
      );
    },
  );

  return Behavior((msg) {
    switch (msg) {
      case SendCommand(:final payload, :final replyTo):
        commandCount++;
        ctx.send(replyTo, 'ACK[$userId #$commandCount]: $payload');
        idleTimer.cancel();
        idleTimer = startIdleTimer();
        return Behavior.same();

      case _InactivityTimeout():
        ctx.logger.logInfo(
          'Session',
          'Idle timeout for $userId. Disconnecting.',
        );
        fsm.switchState(
          SessionPhase.disconnected,
          onExit: () => ctx.logger.logInfo(
            'Session',
            'Leaving disconnected state.',
          ),
        );
        return disconnectedState(ctx, fsm);

      case Disconnect():
        return Behavior.stopped();

      default:
        return Behavior.unhandled();
    }
  });
}

/// Demonstrates a multi-phase functional actor using state functions, child
/// workers, [BehaviorState] exit hooks, [ActorContext.onStop], and self-scheduled
/// timers.
Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);

  final session = system.spawn<SessionMsg>(
    'session',
    createSessionBehavior,
  );

  final client = system.spawn<String>('client', (_) {
    return Behavior((reply) {
      print('Client received -> $reply');
      return Behavior.same();
    });
  });

  // 1. Command before connecting -> logged as unhandled.
  system.send(session, SendCommand('ping', replyTo: client));
  await Future<void>.delayed(const Duration(milliseconds: 30));

  // 2. Failed login -> falls back to disconnected.
  system.send(session, Connect('wrong_token'));
  await Future<void>.delayed(const Duration(milliseconds: 50));

  // 3. Valid login -> enters authenticated state.
  system.send(session, Connect('secret_token'));
  await Future<void>.delayed(const Duration(milliseconds: 50));

  // 4. Send commands -> resets idle timer on each command.
  system.send(session, SendCommand('fetch_profile', replyTo: client));
  system.send(session, SendCommand('update_status', replyTo: client));

  // 5. Wait for inactivity timeout -> transitions back to disconnected.
  await Future<void>.delayed(const Duration(milliseconds: 150));

  await Future<void>.delayed(const Duration(milliseconds: 200));
  system.terminateAll();
}
```

Output:

```txt
[System][Unhandled] SendCommand was not handled by session<NIL, 0> in its current state.
[Session] Connecting with token "wrong_token"...
[Session] Leaving disconnected state.
[System][Termination] Actor auth_worker<NIL, 2> terminated (StoppedGracefully).
[Session] Auth failed (invalid token). Returning to disconnected.
[Session] Leaving connecting state.
[Session] Connecting with token "secret_token"...
[Session] Leaving disconnected state.
[System][Termination] Actor auth_worker<NIL, 3> terminated (StoppedGracefully).
[Session] Authenticated as user_42.
[Session] Leaving connecting state.
Client received -> ACK[user_42 #1]: fetch_profile
Client received -> ACK[user_42 #2]: update_status
[Session] Idle timeout for user_42. Disconnecting.
[Session] Cancelled idle timer for user_42.
[System][Termination] Actor session<NIL, 0> terminated (ForcefullyStopped(manual)).
[Session] Leaving disconnected state.
[Session] Closed in phase: disconnected.
[System][Termination] Actor client<NIL, 1> terminated (ForcefullyStopped(manual)).
```

### Session Lifecycle: Declarative FSM (`FsmBehaviorLogic`)

This example implements the exact same session workflow using `FsmBehaviorLogic` (materialized into a standard `Behavior` via `.toBehavior()`), replacing manual behavior swapping and timer tracking with structured state machine primitives:

- **Explicit State Enum & Pattern Matching:** States are modeled via `SessionState` and handled cleanly with Dart record pattern matching (`switch ((message, state.value))`), including global transitions like `(_, Disconnect())`.
- **Declarative Transitions (`switchState`):** State changes trigger scoped `entry`, `action`, and `exit` hooks automatically without duplicating cleanup logic across message branches.
- **State-Scoped Async Tasks (`invoke` & `AbortSignal`):** Both the authentication check and the inactivity watchdog run inside `invoke((signal) async { ... })`—meaning any pending async work or timer is automatically aborted and cleaned up the moment the actor leaves that state or stops.

[example/session_fsm.dart](https://github.com/mezoni/actor_runtime/blob/main/example/session_fsm.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/extensions/fsm.dart';
import 'package:actor_runtime/extensions/fsm_behavior_logic.dart';

/// Demonstrates authoring an actor with [FsmBehaviorLogic] for state-scoped
/// lifecycle hooks, `invoke`, cancellation, and timeouts.
Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);
  final fsm = Fsm.spawn<SessionMsg, SessionData, SessionState>(
    system,
    'session_sm',
    SessionStateMachine.new,
  );

  final finished = Completer<void>();
  var step = 0;

  fsm.state.listen((state) {
    print(
      '[Client] State: $state | userId: ${fsm.data.userId} | error: ${fsm.data.error}',
    );

    switch (state) {
      case SessionState.connected:
        fsm.send(Disconnect());

      case SessionState.disconnected:
        step++;
        if (step == 1) {
          // Next step after disconnect: test SignUp timeout (600ms > 500ms)
          _connectionTime = const Duration(milliseconds: 600);
          fsm.send(SignUp('new_user_99', 'secret'));
        } else {
          if (!finished.isCompleted) {
            finished.complete();
          }
        }

      default:
        break;
    }
  });

  // Start outside the listener while the machine is idle in `disconnected`
  _connectionTime = const Duration(milliseconds: 100);
  fsm.send(SignIn('user_41', '123'));
  fsm.send(SignIn('user_41', '123')); // Ignored (Behavior.unhandled)

  await finished.future;

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}

Duration _connectionTime = const Duration(milliseconds: 500);

Future<String> _fetch(String url, AbortSignal signal, String userId) {
  final completer = Completer<String>();
  final timer = Timer(_connectionTime, () {
    if (!completer.isCompleted) {
      completer.complete(userId);
    }
  });

  signal.listen((reason) {
    timer.cancel();
    if (!completer.isCompleted) {
      completer.completeError(reason, StackTrace.current);
    }
  });

  return completer.future;
}

class SessionData {
  String? _error;
  String? _userId;

  String? get error => _error;
  String? get userId => _userId;
}

sealed class SessionMsg {}

final class Cancel extends SessionMsg {}

final class Disconnect extends SessionMsg {}

final class SignIn extends SessionMsg {
  final String name;
  final String password;
  SignIn(this.name, this.password);
}

final class SignUp extends SessionMsg {
  final String name;
  final String password;
  SignUp(this.name, this.password);
}

final class _AuthFailed extends SessionMsg {
  final String reason;
  _AuthFailed(this.reason);
}

final class _AuthSucceeded extends SessionMsg {
  final String userId;
  _AuthSucceeded(this.userId);
}

enum SessionState { connected, disconnected, signingIn, signingUp }

final class SessionStateMachine
    extends FsmBehaviorLogic<SessionMsg, SessionData, SessionState> {
  final SessionData _data = SessionData();

  SessionStateMachine(ActorContext<SessionMsg> ctx)
      : super(context: ctx, initialState: SessionState.disconnected);

  @override
  SessionData get data => _data;

  bool get _isAuthenticating =>
      state.value == SessionState.signingIn ||
      state.value == SessionState.signingUp;

  String get _currentOperation =>
      state.value == SessionState.signingIn ? 'signing in' : 'signing up';

  @override
  void onStop() {
    context.system.logger.logInfo(
      'SessionFSM',
      'FSM stopped.',
    );
  }

  @override
  Behavior<SessionMsg> process(SessionMsg message) {
    switch (message) {
      case SignIn():
        if (state.value != SessionState.disconnected) {
          return Behavior.unhandled();
        }

        _startAuth(
          targetState: SessionState.signingIn,
          endpoint: 'sign-in',
          userName: message.name,
        );

      case SignUp():
        if (state.value != SessionState.disconnected) {
          return Behavior.unhandled();
        }

        _startAuth(
          targetState: SessionState.signingUp,
          endpoint: 'sign-up',
          userName: message.name,
        );

      case Cancel():
        if (!_isAuthenticating) {
          return Behavior.unhandled();
        }

        _data._error = 'Canceled while $_currentOperation.';
        switchState(SessionState.disconnected);

      case Disconnect():
        if (state.value != SessionState.connected) {
          return Behavior.unhandled();
        }

        _data._userId = null;
        _data._error = null;
        switchState(SessionState.disconnected);

      case _AuthSucceeded():
        if (!_isAuthenticating) {
          return Behavior.unhandled();
        }

        _data._userId = message.userId;
        _data._error = null;
        switchState(SessionState.connected);

      case _AuthFailed():
        if (!_isAuthenticating) {
          return Behavior.unhandled();
        }

        _data._error = 'Error while $_currentOperation: ${message.reason}';
        switchState(SessionState.disconnected);
    }

    return Behavior.same();
  }

  void _startAuth({
    required SessionState targetState,
    required String endpoint,
    required String userName,
  }) {
    switchState(
      targetState,
      entry: () => _data._error = null,
      action: () {
        invoke(
          (signal) => _fetch(endpoint, signal, userName),
          timeout: const Duration(milliseconds: 500),
          onDone: (userId) => sendToSelf(_AuthSucceeded(userId)),
          onError: (error, _) => sendToSelf(_AuthFailed(error.toString())),
          onTimeout: () => sendToSelf(_AuthFailed('Request timed out')),
        );
      },
    );
  }
}
```

Output:

```txt
[Client] State: SessionState.signingIn | userId: null | error: null
[System][Unhandled] SignIn was not handled by session_sm<NIL, 0> in its current state.
[Client] State: SessionState.connected | userId: user_41 | error: null
[Client] State: SessionState.disconnected | userId: null | error: null
[Client] State: SessionState.signingUp | userId: null | error: null
[Client] State: SessionState.disconnected | userId: null | error: Error while signing up: Request timed out
[System][Termination] Actor session_sm<NIL, 0> terminated (ForcefullyStopped(manual)).
[SessionFSM] FSM stopped.
```

### Reactive State & Selectors (`spawnStateful` & `selectState`)

`spawnStateful` brings Bloc / StateNotifier-style state management into the actor model without coupling your actor's core loop to Dart `Stream`s. An actor holds an immutable `State`, transitions synchronously on each incoming `Cmd`, and pushes updates only when state actually changes:

- **Zero-Allocation Push Observers (`subscribeState` & `ActorObserver`):** Attach lightweight callbacks with optional initial snapshot replay (`replayCurrent: true`) and automatic change deduplication (`emitOnlyOnChange: true`).
- **Fine-Grained Slice Selectors (`selectState` & `toSelectedStream`):** Subscribe to a derived slice of state (such as `state.name` or `state.unreadNotifications`) so observers and UI widgets rebuild only when their specific slice changes.
- **Lazy Dart `Stream` Bridges (`toStateStream`):** Expose actor state or selected slices as standard lazy `Stream`s that subscribe on `listen` and unsubscribe cleanly on `cancel`.

[example/stateful_actor.dart](https://github.com/mezoni/actor_runtime/blob/main/example/stateful_actor.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/stateful.dart';

final class ProfileState {
  final String name;
  final int unreadNotifications;

  const ProfileState({
    required this.name,
    required this.unreadNotifications,
  });

  @override
  bool operator ==(Object other) =>
      identical(this, other) ||
      (other is ProfileState &&
          name == other.name &&
          unreadNotifications == other.unreadNotifications);

  @override
  int get hashCode => Object.hash(name, unreadNotifications);
}

sealed class ProfileCmd {}

final class RenameUser extends ProfileCmd {
  final String newName;
  RenameUser(this.newName);
}

final class IncrementBadge extends ProfileCmd {}

Future<void> main() async {
  final system = ActorSystem();

  final profileActor = system.spawnStateful<ProfileCmd, ProfileState>(
    'UserProfile',
    initialState: const ProfileState(name: 'Alice', unreadNotifications: 0),
    onCommand: (ctx, state, cmd) {
      return switch (cmd) {
        RenameUser(:final newName) => ProfileState(
            name: newName,
            unreadNotifications: state.unreadNotifications,
          ),
        IncrementBadge() => ProfileState(
            name: state.name,
            unreadNotifications: state.unreadNotifications + 1,
          ),
      };
    },
  );

  // Header widget cares ONLY about `name` — badge updates will NOT trigger it!
  final headerSub = profileActor.selectState<ProfileState, String>(
    system,
    selector: (s) => s.name,
    observer: ActorObserver(
      onData: (name) => print('[Header UI] Rebuilt with name: $name'),
    ),
  );

  // Badge widget cares ONLY about `unreadNotifications`
  final badgeStreamSub = profileActor
      .toSelectedStream<ProfileState, int>(
        system,
        selector: (s) => s.unreadNotifications,
      )
      .listen((count) => print('[Badge UI] Rebuilt with count: $count'));

  system.send(profileActor, IncrementBadge()); // Triggers ONLY Badge UI
  system.send(profileActor, IncrementBadge()); // Triggers ONLY Badge UI
  system.send(profileActor, RenameUser('Bob')); // Triggers ONLY Header UI

  await Future<void>.delayed(const Duration(milliseconds: 200));

  headerSub.unsubscribe();
  await badgeStreamSub.cancel();

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}
```

Output:

```txt
[Header UI] Rebuilt with name: Alice
[Header UI] Rebuilt with name: Bob
[Badge UI] Rebuilt with count: 0
[Badge UI] Rebuilt with count: 1
[Badge UI] Rebuilt with count: 2
```

### Offloading CPU-Bound Work to Isolates (`spawnInIsolate` vs `IsolateWorker`)

This example executes the same CPU-intensive prime-counting computation (`countPrimes`) inside a dedicated `Isolate` while keeping the main isolate's event loop responsive (`Heartbeat` ticks smoothly), contrasting the two isolation levels:

- **Full Actor Bridge (`spawnInIsolate` + `ask`):** Spawns a full `Behavior` inside the isolate using a `MessageEnvelope` protocol (`HeavyMathMsg` / `ComputePrimeCount`). Because a worker actor inside the isolate cannot route replies directly to `ActorRef` addresses belonging to the host `ActorSystem`, the isolate bridge uses `MessageEnvelopeUtils.rebindReplyTo` in place to bind a per-request reply bridge on the host to a local proxy `ActorRef` inside the isolate—avoiding message cloning while `msg.reply(ctx, count)` routes results transparently across the isolate boundary.
- **Event-Driven Worker Facade (`spawnIsolateWorker`):** Built directly on top of `spawnInIsolate`, this facade hides `ActorRef` addresses and custom `MessageEnvelope` protocols behind a dedicated worker handle (`IsolateWorker`) that executes a pure function (`countPrimes`) with a configured timeout and delivers results or errors via `onDone` and `onError` callbacks.
- **Immediate Handle & Startup Buffering:** `spawnInIsolate` immediately returns an `ActorRef` and `spawnIsolateWorker` immediately returns an `IsolateWorker` (no `await` required) while the backing `Isolate` boots in the background; any messages sent in the meantime are buffered and flushed once the isolate signals readiness.

[example/isolate_example.dart](https://github.com/mezoni/actor_runtime/blob/main/example/isolate_example.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor.dart';
import 'package:actor_runtime/extensions/isolate_worker.dart';

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  await _runActorIsolateExample(system);
  await _runWorkerFacadeExample(system);

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}

/// Shared CPU-bound computation executed inside the worker isolate.
int countPrimes(int maxNumber) {
  if (maxNumber < 2) {
    return 0;
  }

  var count = 0;
  for (var n = 2; n <= maxNumber; n++) {
    var isPrime = true;
    for (var i = 2; i * i <= n; i++) {
      if (n % i == 0) {
        isPrime = false;
        break;
      }
    }

    if (isPrime) {
      count++;
    }
  }

  return count;
}

Behavior<HeavyMathMsg> createHeavyMathActor(ActorContext<HeavyMathMsg> ctx) {
  return Behavior<HeavyMathMsg>((msg) {
    final env = ctx.envelope;
    switch (msg) {
      case ComputePrimeCount(:final maxNumber):
        final count = countPrimes(maxNumber);
        env.reply(msg, count);
    }
    return Behavior.same();
  });
}

Future<void> _runActorIsolateExample(ActorSystem system) async {
  print('--- Full Actor Bridge (spawnInIsolate + ask) ---');

  final mathActor = system.spawnInIsolate<HeavyMathMsg>(
    'MathIsolateActor',
    createHeavyMathActor,
  );

  final heartbeat = Timer.periodic(const Duration(milliseconds: 75), (t) {
    print('[Main Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  final done = Completer<void>();
  system.ask(
    mathActor,
    ComputePrimeCount(3000000),
    timeout: const Duration(seconds: 5),
    onDone: (primeCount) {
      heartbeat.cancel();
      print('[Main Thread] Actor result: $primeCount primes found.');
      done.complete();
    },
    onError: (error, _) {
      heartbeat.cancel();
      print('[Main Thread] Actor failed: $error');
      done.complete();
    },
  );

  await done.future;
  system.stop(mathActor);
}

Future<void> _runWorkerFacadeExample(ActorSystem system) async {
  print('\n--- IsolateWorker Facade (spawnIsolateWorker + execute) ---');

  final heartbeat = Timer.periodic(const Duration(milliseconds: 150), (t) {
    print('[Main Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  final done = Completer<void>();
  final worker = system.spawnIsolateWorker(
    'MathIsolateWorker',
    3000000,
    timeout: const Duration(seconds: 5),
    countPrimes,
    onDone: (primeCount) {
      heartbeat.cancel();
      print('[Main Thread] Worker result: $primeCount primes found.');
      done.complete();
    },
    onError: (error, _) {
      heartbeat.cancel();
      print('[Main Thread] Worker failed: $error');
      done.complete();
    },
  );

  await done.future;
  worker.stop();
}

final class ComputePrimeCount extends HeavyMathMsg
    implements Ask<HeavyMathMsg, int> {
  final int maxNumber;

  ComputePrimeCount(this.maxNumber);
}

sealed class HeavyMathMsg {}
```

Output:

```txt
--- Full Actor Bridge (spawnInIsolate + ask) ---
[Main Thread] Heartbeat #26 (UI responsive)
[Main Thread] Actor result: 216816 primes found.
  [System][Termination] Actor AskTemp_MathIsolateActor<NIL, 1> terminated (StoppedGracefully).
  [System][Termination] Actor MathIsolateActor<NIL, 0> terminated (ForcefullyStopped(manual)).

--- IsolateWorker Facade (spawnIsolateWorker + execute) ---
[Main Thread] Heartbeat #5 (UI responsive)
[Main Thread] Heartbeat #6 (UI responsive)
[Main Thread] Heartbeat #7 (UI responsive)
[Main Thread] Heartbeat #8 (UI responsive)
[Main Thread] Heartbeat #9 (UI responsive)
[Main Thread] Heartbeat #10 (UI responsive)
[Main Thread] Heartbeat #11 (UI responsive)
[Main Thread] Heartbeat #12 (UI responsive)
[Main Thread] Heartbeat #14 (UI responsive)
[Main Thread] Heartbeat #15 (UI responsive)
[Main Thread] Heartbeat #16 (UI responsive)
  [System][Termination] Actor MathIsolateWorker<NIL, 2> terminated (ForcefullyStopped(manual)).
[Main Thread] Worker result: 216816 primes found.
  [System][Termination] Actor AskTemp_MathIsolateWorker<NIL, 3> terminated (StoppedGracefully).
  [System][DeadLetter] _ExternalTargetTerminated for AskTemp_MathIsolateWorker<NIL, 3> dropped (reason: actor stopped).
```

### Polymorphic Stateful Isolate Actors (`IsolateMessage<Msg>` + `askAsync` / `request`)

This example demonstrates a stateful isolate actor (`createHeavyMathActor`) that maintains internal state across messages (a computation cache and request counter) and handles a polymorphic `sealed class` protocol with different response types (`int`, `String`) as well as fire-and-forget commands (`ClearCache`):

- **Typed Isolate Protocol (`MessageEnvelope<Msg, Res>`):** Implementing `IMessageEnvelope` on the sealed root protocol and mixing in `MessageEnvelope<HeavyMathMsg, Res>` on each command lets `spawnInIsolate` bind and rebind reply targets in place via `MessageEnvelopeUtils.rebindReplyTo` without message cloning or manual `copyWith` boilerplate, while keeping each request's response type strictly typed (`int`, `String`, `void`) via `msg.reply(ctx, ...)`.
- **Compile-Time Exhaustiveness:** Using a `sealed class` protocol ensures the Dart compiler verifies that every message subtype implements `IMessageEnvelope` and is handled inside the isolate actor's `switch` expression.
- **Multiple Interaction Styles:** Demonstrates event-driven `system.ask` callbacks, `Future`-based `system.askAsync` calls (serving cached results immediately without blocking the host event loop), and fire-and-forget `system.send` commands (`MessagingContract.noReply`) on the same isolate actor.

[example/isolate_polymorphic_actor.dart](https://github.com/mezoni/actor_runtime/blob/main/example/isolate_polymorphic_actor.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor.dart';

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  final mathActor = system.spawnInIsolate<HeavyMathMsg>(
    'MathIsolateActor',
    createHeavyMathActor,
  );

  final heartbeat = Timer.periodic(const Duration(milliseconds: 150), (t) {
    print('[Main UI Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  try {
    // 1. Event-driven callback style (`system.ask`) -> returns `int`
    print('[Main] 1. Sending ComputePrimeCount via system.ask...');
    final firstDone = Completer<void>();
    system.ask(
      mathActor,
      ComputePrimeCount(3000000),
      timeout: const Duration(seconds: 5),
      onDone: (primeCount) {
        print('[Main]    -> Computed primes: $primeCount');
        firstDone.complete();
      },
      onError: (error, _) {
        print('[Main]    -> Error: $error');
        firstDone.complete();
      },
    );
    await firstDone.future;

    // 2. Future/async style (`system.askAsync`) -> returns `int` (from cache)
    print('[Main] 2. Sending same ComputePrimeCount via system.askAsync...');
    final cachedCount = await system.askAsync(
      mathActor,
      ComputePrimeCount(3000000),
      timeout: const Duration(seconds: 5),
    );
    print('[Main]    -> Cached primes: $cachedCount');

    // 3. Different response type (`String`) on the same isolate actor
    print('[Main] 3. Querying GetCacheSummary via system.askAsync...');
    final summary = await system.askAsync(
      mathActor,
      GetCacheSummary(),
      timeout: const Duration(seconds: 5),
    );
    print('[Main]    -> Actor state summary: $summary');

    // 4. Fire-and-forget (`system.send`) without replyTo
    print('[Main] 4. Sending ClearCache via system.send...');
    system.send(mathActor, ClearCache());

    final afterClear = await system.askAsync(
      mathActor,
      GetCacheSummary(),
      timeout: const Duration(seconds: 5),
    );
    print('[Main]    -> After reset: $afterClear');
  } finally {
    heartbeat.cancel();
    system.stop(mathActor);

    await Future<void>.delayed(Duration(milliseconds: 200));
    system.terminateAll();
  }
}

/// Stateful actor running on a dedicated isolate.
Behavior<HeavyMathMsg> createHeavyMathActor(ActorContext<HeavyMathMsg> ctx) {
  final logger = ctx.logger;
  final cache = <int, int>{};
  var requestCount = 0;

  bool isPrime(int n) {
    if (n < 2) {
      return false;
    }

    for (var i = 2; i * i <= n; i++) {
      if (n % i == 0) {
        return false;
      }
    }

    return true;
  }

  return Behavior<HeavyMathMsg>((msg) {
    final env = ctx.envelope;
    switch (msg) {
      case ComputePrimeCount(:final maxNumber):
        requestCount++;
        final cached = cache[maxNumber];
        if (cached != null) {
          env.reply(msg, cached);
          return Behavior.same();
        }

        var count = 0;
        for (var i = 2; i <= maxNumber; i++) {
          if (isPrime(i)) count++;
        }

        cache[maxNumber] = count;
        env.reply(msg, count);
        return Behavior.same();

      case GetCacheSummary():
        final summary =
            'totalRequests=$requestCount, cachedKeys=${cache.keys.toList()}';
        env.reply(msg, summary);
        return Behavior.same();

      case ClearCache():
        cache.clear();
        requestCount = 0;
        logger.logInfo(
          'MathIsolateActor',
          'Cache cleared.',
        );
        return Behavior.same();
    }
  });
}

/// Fire-and-forget command (`tell`): resets actor state without a reply.
final class ClearCache extends HeavyMathMsg {}

/// Request returning an [int] (number of primes).
final class ComputePrimeCount extends HeavyMathMsg
    implements Ask<HeavyMathMsg, int> {
  final int maxNumber;

  ComputePrimeCount(this.maxNumber);
}

/// Request returning a [String] (human-readable cache summary).
final class GetCacheSummary extends HeavyMathMsg
    implements Ask<HeavyMathMsg, String> {}

sealed class HeavyMathMsg {}
```

Output:

```txt
[Main] 1. Sending ComputePrimeCount via system.ask...
[Main UI Thread] Heartbeat #13 (UI responsive)
[Main]    -> Computed primes: 216816
  [System][Termination] Actor AskTemp_MathIsolateActor<NIL, 1> terminated (StoppedGracefully).
[Main] 2. Sending same ComputePrimeCount via system.askAsync...
  [System][Termination] Actor AskTemp_MathIsolateActor<NIL, 2> terminated (StoppedGracefully).
[Main]    -> Cached primes: 216816
[Main] 3. Querying GetCacheSummary via system.askAsync...
  [System][Termination] Actor AskTemp_MathIsolateActor<NIL, 3> terminated (StoppedGracefully).
[Main]    -> Actor state summary: totalRequests=2, cachedKeys=[3000000]
[Main] 4. Sending ClearCache via system.send...
  [System][Termination] Actor AskTemp_MathIsolateActor<NIL, 4> terminated (StoppedGracefully).
[Main]    -> After reset: totalRequests=0, cachedKeys=[]
  [System][Termination] Actor MathIsolateActor<NIL, 0> terminated (ForcefullyStopped(manual)).
```

### Hard Cancellation & Managed Lifecycle (`IsolateWorker` vs `compute()`)

This example runs two sequential 5-step synchronous computations (`_steppedComputation`, 2000 ms total) and triggers an `AbortController` signal at 1000 ms, highlighting the key operational difference between one-shot isolate helpers and a managed `IsolateWorker`:

- **Unstoppable One-Shot Execution (`Isolate.run()` / `compute()`):** Once started, the caller holds only a `Future` with no handle to the underlying `Isolate`. Triggering `AbortSignal` cannot terminate the background thread—it keeps burning CPU through all 5 steps until completion.
- **Immediate Hard Termination (`IsolateWorker` + `worker.stop()`):** Because `IsolateWorker` is backed by a supervised `ActorRef` inside `ActorSystem`, wiring `signal.listen` to `worker.stop()` immediately kills the backing isolate mid-execution (stopping at step 2/5), cancels pending `execute` requests via `onError`, and cleans up temporary ask actors.

[example/isolate_worker_vs_compute.dart](https://github.com/mezoni/actor_runtime/blob/main/example/isolate_worker_vs_compute.dart)

```dart
import 'dart:async';
import 'dart:isolate';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/extensions/isolate_worker.dart';

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  await _runComputeExample();
  print('\n--------------------------------------------------\n');
  await _runWorkerFacadeExample(system);

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}

String _steppedComputation(int steps) {
  for (var step = 1; step <= steps; step++) {
    final sw = Stopwatch()..start();
    while (sw.elapsed < const Duration(milliseconds: 400)) {}
    print('[Isolate] step $step/$steps');
  }
  print('[Isolate] Done');
  return 'Completed $steps steps';
}

Future<void> _runComputeExample() async {
  print('--- 1. Isolate.run() / compute() (Unstoppable) ---');

  final abortController = AbortController();
  final startedAt = DateTime.now();

  abortController.signal.listen((e) {
    final elapsed = DateTime.now().difference(startedAt).inMilliseconds;
    print(
        '[Main Thread] Aborted ($e) at ${elapsed}ms -> cannot stop Isolate.run()');
  });

  final abortTimer = Timer(const Duration(milliseconds: 1000), () {
    final elapsed = DateTime.now().difference(startedAt).inMilliseconds;
    print('[Main Thread] Triggering abort at ${elapsed}ms...');
    abortController.abort();
  });

  final result = await Isolate.run(() => _steppedComputation(5));
  abortTimer.cancel();

  print('[Main Thread] Result: $result');
}

Future<void> _runWorkerFacadeExample(ActorSystem system) async {
  print('--- 2. IsolateWorker (Hard Stop via AbortSignal) ---');

  final abortController = AbortController();
  final startedAt = DateTime.now();
  final done = Completer<void>();

  final abortTimer = Timer(const Duration(milliseconds: 1000), () {
    final elapsed = DateTime.now().difference(startedAt).inMilliseconds;
    print('[Main Thread] Triggering abort at ${elapsed}ms...');
    abortController.abort();
  });

  final worker = system.spawnIsolateWorker(
    'SteppedIsolateWorker',
    5,
    _steppedComputation,
    timeout: const Duration(seconds: 5),
    onDone: (result) {
      abortTimer.cancel();
      print('[Main Thread] Result: $result');
      if (!done.isCompleted) done.complete();
    },
    onError: (error, _) {
      abortTimer.cancel();
      print('[Main Thread] Worker failed: $error');
      if (!done.isCompleted) done.complete();
    },
  );

  abortController.signal.listen((e) {
    final elapsed = DateTime.now().difference(startedAt).inMilliseconds;
    print('[Main Thread] Aborted ($e) at ${elapsed}ms -> stopping worker');
    worker.stop();
  });

  await done.future;

  // Wait 1200ms to prove steps 4..5 never run
  await Future<void>.delayed(const Duration(milliseconds: 1200));
  print('[Main Thread] Exit.');
}
```

Output:

```txt
--- 1. Isolate.run() / compute() (Unstoppable) ---
[Isolate] step 1/5
[Isolate] step 2/5
[Main Thread] Triggering abort at 1007ms...
[Main Thread] Aborted (AbortException) at 1015ms -> cannot stop Isolate.run()
[Isolate] step 3/5
[Isolate] step 4/5
[Isolate] step 5/5
[Isolate] Done
[Main Thread] Result: Completed 5 steps

--------------------------------------------------

--- 2. IsolateWorker (Hard Stop via AbortSignal) ---
[Isolate] step 1/5
[Isolate] step 2/5
[Main Thread] Triggering abort at 1003ms...
[Main Thread] Aborted (AbortException) at 1003ms -> stopping worker
  [System][Termination] Actor SteppedIsolateWorker<NIL, 0> terminated (ForcefullyStopped(manual)).
[Main Thread] Worker failed: Bad state: Target actor SteppedIsolateWorker<NIL, 0> terminated before replying (ForcefullyStopped(manual))
  [System][Termination] Actor AskTemp_SteppedIsolateWorker<NIL, 1> terminated (StoppedGracefully).
[Main Thread] Exit.
```

### Causal Audit & Event Diagrams (`CausalTracer` & Formatters)

Because `ActorSystem` models every message arrival as a causal `<T, M, A, P>` event (`ActorEvent`), attaching a `CausalTracer` (`onEvent: tracer.record`) captures the execution graph without changing actor logic:

- **Non-Invasive Recording & Indexing:** Stores events in an optional bounded FIFO buffer (`maxEvents`) indexed by event ID, activator ID, creation event ID, and target actor.
- **Graph Queries & Root-Cause Backtracking:** `where(...)` filters recorded events by actor, message type, or ID range, while `causalChainTo(eventId)` reconstructs the ancestor chain back to the earliest retained trigger.
- **ASCII & Mermaid Visualization (`CausalAsciiFormatter` / `CausalMermaidFormatter`):** `toAsciiTrees()` renders indented causal trees (including spawned child actors per event and `precursorId` annotations), and `toMermaidFlowchart()` exports diagrams distinguishing causal activation (`activatorId` solid links) from actor creation (`created`) and mailbox receipt order (`precursor` dotted links).

[example/causal_audit.dart](https://github.com/mezoni/actor_runtime/blob/main/example/causal_audit.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/causal_formatters.dart';
import 'package:actor_runtime/extensions/causal_tracer.dart';

Future<void> main() async {
  final tracer = CausalTracer(maxEvents: 100);
  final system = ActorSystem(
    onEvent: tracer.record,
  );

  system.logger.listen(print);

  final checkout = system.spawn<CheckoutMsg>(
    'checkout',
    _checkoutCoordinator,
  );

  // Trigger an external root event (activatorId == null).
  system.send(checkout, PlaceOrder('ORD-77', 150));

  await Future<void>.delayed(const Duration(milliseconds: 200));

  // 1. Render hierarchical ASCII tree with spawned child actors and payloads.
  print('\n--- ASCII Causal Tree ---');
  print(tracer.toAsciiTrees(includePayload: true));

  // 2. Backtrack causal ancestor chain for a specific downstream message type.
  final approvals = tracer.where(messageType: PaymentApproved);
  if (approvals.isNotEmpty) {
    final chain = tracer.causalChainTo(approvals.first.id);
    print('\n--- Causal Chain to ${approvals.first.message.runtimeType} ---');
    print(
      chain
          .map((e) => 'evt#${e.id}(${e.target.name}: ${e.message})')
          .join(' -> '),
    );
  }

  // 3. Export Mermaid.js diagram showing activation (A) and precursor (P) links.
  print('\n--- Mermaid Flowchart ---');
  print(tracer.toMermaidFlowchart());
  print('');

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}

// ---------------------------------------------------------------------------
// Domain messages.
// ---------------------------------------------------------------------------

sealed class CheckoutMsg {}

final class PlaceOrder extends CheckoutMsg {
  final String orderId;
  final int amount;
  PlaceOrder(this.orderId, this.amount);

  @override
  String toString() => 'PlaceOrder($orderId, \$$amount)';
}

final class PaymentApproved extends CheckoutMsg {
  final String orderId;
  PaymentApproved(this.orderId);

  @override
  String toString() => 'PaymentApproved($orderId)';
}

final class InventoryReserved extends CheckoutMsg {
  final String orderId;
  InventoryReserved(this.orderId);

  @override
  String toString() => 'InventoryReserved($orderId)';
}

// ---------------------------------------------------------------------------
// Actors participating in the causal workflow.
// ---------------------------------------------------------------------------

Behavior<CheckoutMsg> _checkoutCoordinator(ActorContext<CheckoutMsg> ctx) {
  var paid = false;
  var reserved = false;

  return Behavior((msg) {
    final system = ctx.system;
    final logger = system.logger;
    switch (msg) {
      case PlaceOrder(:final orderId, :final amount):
        // Spawn ephemeral child workers during this event (tracked via creationEventId).
        final paymentWorker = ctx.spawn<int>('payment_worker', (wCtx) {
          return Behavior((amt) {
            wCtx.send(ctx.self, PaymentApproved(orderId));
            return Behavior.stopped();
          });
        });

        final inventoryWorker = ctx.spawn<String>('inventory_worker', (wCtx) {
          return Behavior((id) {
            wCtx.send(ctx.self, InventoryReserved(id));
            return Behavior.stopped();
          });
        });

        ctx.send(paymentWorker, amount);
        ctx.send(inventoryWorker, orderId);
        return Behavior.same();

      case PaymentApproved(:final orderId):
        paid = true;
        if (paid && reserved) {
          logger.logInfo('Checkout', 'Order $orderId completed.');
        }
        return Behavior.same();

      case InventoryReserved(:final orderId):
        reserved = true;
        if (paid && reserved) {
          logger.logInfo('Checkout', 'Order $orderId completed.');
        }
        return Behavior.same();
    }
  });
}
```

Output:

```txt
[System][Termination] Actor payment_worker<evt#1, 0> terminated (StoppedGracefully).
[System][Termination] Actor inventory_worker<evt#1, 1> terminated (StoppedGracefully).
[Checkout] Order ORD-77 completed.

--- ASCII Causal Tree ---
[evt#1] checkout<NIL, 0> : PlaceOrder (PlaceOrder(ORD-77, $150)) [P: NIL]
├─* (spawned) payment_worker<evt#1, 0>
├─* (spawned) inventory_worker<evt#1, 1>
├─▶ [evt#2] payment_worker<evt#1, 0> : int (150) [P: evt#1]
│   └─▶ [evt#4] checkout<NIL, 0> : PaymentApproved (PaymentApproved(ORD-77)) [P: evt#1]
└─▶ [evt#3] inventory_worker<evt#1, 1> : String (ORD-77) [P: evt#1]
    └─▶ [evt#5] checkout<NIL, 0> : InventoryReserved (InventoryReserved(ORD-77)) [P: evt#4]

--- Causal Chain to PaymentApproved ---
evt#1(checkout: PlaceOrder(ORD-77, $150)) -> evt#2(payment_worker: 150) -> evt#4(checkout: PaymentApproved(ORD-77))

--- Mermaid Flowchart ---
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

[System][Termination] Actor checkout<NIL, 0> terminated (ForcefullyStopped(manual)).
```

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

[example/event_bus.dart](https://github.com/mezoni/actor_runtime/blob/main/example/event_bus.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/event_bus.dart';

sealed class DomainEvent {}

final class OrderPaid extends DomainEvent {
  final String orderId;
  final double total;
  OrderPaid(this.orderId, this.total);
}

final class UserLoggedIn extends DomainEvent {
  final String username;
  UserLoggedIn(this.username);
}

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);
  final bus = ActorEventBus.spawn(system);

  // 1. Exact type subscription: receives ONLY OrderPaid events
  final emailActor = system.spawn<OrderPaid>('EmailService', (ctx) {
    return Behavior((event) {
      print(
        '[EmailService] Sending receipt for ${event.orderId} (\$${event.total})',
      );
      return Behavior.same();
    });
  });
  bus.subscribe<OrderPaid>(emailActor);

  // 2. Base type subscription: receives ALL DomainEvent subtypes
  final auditActor = system.spawn<DomainEvent>('AuditLog', (ctx) {
    return Behavior((event) {
      print('[AuditLog] Recorded event: ${event.runtimeType}');
      return Behavior.same();
    });
  });
  bus.subscribe<DomainEvent>(auditActor, matchSubtypes: true);

  // 3. Topic subscription: receives events published specifically to 'orders.vip'
  final vipAlerts = system.spawn<OrderPaid>('VipAlerts', (ctx) {
    return Behavior((event) {
      print('[VipAlerts] High-value order ${event.orderId}!');
      return Behavior.same();
    });
  });
  bus.subscribeTopic<OrderPaid>('orders.vip', vipAlerts);

  // Publish events without knowing who is listening
  bus.publish(UserLoggedIn('alice'));
  bus.publish(OrderPaid('ORD-1', 25.0));
  bus.publish(OrderPaid('ORD-2', 999.0), topic: 'orders.vip');

  await Future<void>.delayed(const Duration(milliseconds: 20));

  // 4. Automatic DeathWatch cleanup: stopping a subscriber purges its
  // subscriptions automatically without manual unsubscribe or DeadLetters.
  system.stop(vipAlerts);
  await Future<void>.delayed(const Duration(milliseconds: 20));

  bus.publish(OrderPaid('ORD-3', 5000.0), topic: 'orders.vip');

  await Future<void>.delayed(const Duration(milliseconds: 200));
  system.terminateAll();
}
```

Output:

```txt
[AuditLog] Recorded event: UserLoggedIn
[EmailService] Sending receipt for ORD-1 ($25.0)
[AuditLog] Recorded event: OrderPaid
[EmailService] Sending receipt for ORD-2 ($999.0)
[AuditLog] Recorded event: OrderPaid
[VipAlerts] High-value order ORD-2!
[System][Termination] Actor VipAlerts<NIL, 3> terminated (ForcefullyStopped(manual)).
[EmailService] Sending receipt for ORD-3 ($5000.0)
[AuditLog] Recorded event: OrderPaid
[System][Termination] Actor EventBus<NIL, 0> terminated (ForcefullyStopped(manual)).
[System][Termination] Actor EmailService<NIL, 1> terminated (ForcefullyStopped(manual)).
[System][Termination] Actor AuditLog<NIL, 2> terminated (ForcefullyStopped(manual)).
```

For UI-oriented applications (such as Flutter), screen- or widget-scoped actors can subscribe on mount and simply stop when the view disposes:

[example/event_bus_lifecycle.dart](https://github.com/mezoni/actor_runtime/blob/main/example/event_bus_lifecycle.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/event_bus.dart';

sealed class AppEvent {}

final class UserLoggedIn extends AppEvent {
  final String username;
  UserLoggedIn(this.username);
}

final class UserLoggedOut extends AppEvent {}

final class CartUpdated extends AppEvent {
  final int itemCount;
  CartUpdated(this.itemCount);
}

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);
  final bus = ActorEventBus.spawn(system);

  // 1. Global analytics actor: lives for the entire app session
  final analytics = system.spawn<AppEvent>('AppAnalytics', (ctx) {
    return Behavior((event) {
      print('[Analytics] Tracked ${event.runtimeType}');
      return Behavior.same();
    });
  });
  bus.subscribe<AppEvent>(analytics, matchSubtypes: true);

  // 2. Screen-scoped actor: lives only while the screen is mounted
  final profileScreen = system.spawn<UserLoggedIn>('ProfileScreen', (ctx) {
    return Behavior((event) {
      print('[ProfileScreen] Rendering profile for @${event.username}');
      return Behavior.same();
    });
  });
  bus.subscribe<UserLoggedIn>(profileScreen);

  // 3. Topic subscriber for a specific UI widget (e.g., AppBar cart badge)
  final cartBadge = system.spawn<CartUpdated>('CartBadgeWidget', (ctx) {
    return Behavior((event) {
      print('[CartBadge] Badge count -> ${event.itemCount}');
      return Behavior.same();
    });
  });
  bus.subscribeTopic<CartUpdated>('ui.cart_badge', cartBadge);

  bus.publish(UserLoggedIn('alice'));
  bus.publish(CartUpdated(3), topic: 'ui.cart_badge');

  await Future<void>.delayed(const Duration(milliseconds: 20));

  // Simulate screen dispose: stopping the actor automatically removes its
  // subscriptions via DeathWatch—preventing memory leaks and stale UI updates.
  print('\n--- Closing ProfileScreen ---');
  system.stop(profileScreen);
  await Future<void>.delayed(const Duration(milliseconds: 20));

  bus.publish(UserLoggedIn('bob'));
  bus.publish(UserLoggedOut());

  await Future<void>.delayed(const Duration(milliseconds: 200));
  system.terminateAll();
}
```

Output:

```txt
[Analytics] Tracked UserLoggedIn
[ProfileScreen] Rendering profile for @alice
[Analytics] Tracked CartUpdated
[CartBadge] Badge count -> 3

--- Closing ProfileScreen ---
[System][Termination] Actor ProfileScreen<NIL, 2> terminated (ForcefullyStopped(manual)).
[Analytics] Tracked UserLoggedIn
[Analytics] Tracked UserLoggedOut
[System][Termination] Actor EventBus<NIL, 0> terminated (ForcefullyStopped(manual)).
[System][Termination] Actor AppAnalytics<NIL, 1> terminated (ForcefullyStopped(manual)).
[System][Termination] Actor CartBadgeWidget<NIL, 3> terminated (ForcefullyStopped(manual)).
```

### Circuit Breaker (`CircuitBreaker`)

`CircuitBreaker` protects external services (HTTP APIs, databases, payment gateways) from cascading failures by wrapping calls in a 3-state state machine (`closed` -> `open` -> `halfOpen`):

- **Failure Threshold & Fast-Fail (`closed` -> `open`):** After `maxFailures` consecutive errors, the breaker trips to `open` and rejects subsequent calls immediately with `CircuitBreakerOpenException` (including `remainingCooldown` computed from the deterministic `Scheduler.now` clock) without invoking the underlying task.
- **Controlled Recovery (`open` -> `halfOpen` -> `closed`):** Once `resetTimeout` elapses, a single probe call is permitted while concurrent calls continue to fail fast. If the probe succeeds, the breaker closes; if it fails, it re-opens immediately.
- **Dual API (CPS & Async):** External callers can use `executeAsync` (with `async/await`) or non-blocking CPS `execute`, while actors inside a `Behavior` can send `ExecuteProtected` directly to `breaker.ref` via `ctx.ask`.

[example/circuit_breaker.dart](https://github.com/mezoni/actor_runtime/blob/main/example/circuit_breaker.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/circuit_breaker.dart';

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);

  final breaker = CircuitBreaker.spawn(
    system,
    name: 'PaymentGatewayBreaker',
    maxFailures: 2,
    resetTimeout: const Duration(milliseconds: 300),
    onStateChange: (from, to) {
      print('[StateChange] ${from.name} -> ${to.name}');
    },
  );

  var gatewayHealthy = false;
  var attempt = 0;

  Future<String> chargePayment() async {
    attempt++;
    if (!gatewayHealthy) {
      throw StateError('Payment gateway 503 (attempt #$attempt)');
    }
    return 'RECEIPT-#$attempt';
  }

  // 1. Two consecutive failures trip the breaker: Closed -> Open
  for (var i = 0; i < 2; i++) {
    try {
      await breaker.executeAsync(
        chargePayment,
        timeout: const Duration(seconds: 5),
      );
      // CircuitBreakerOpenException or StateError is expected when rejecting calls.
      // ignore: avoid_catching_errors
    } on StateError catch (e) {
      print('Call failed: $e');
    }
  }

  // 2. While Open, calls fail fast without invoking chargePayment()
  try {
    await breaker.executeAsync(
      chargePayment,
      timeout: const Duration(seconds: 5),
    );
  } on CircuitBreakerOpenException catch (e) {
    print('Fast-failed: $e');
  }

  // 3. Wait for resetTimeout -> breaker transitions to HalfOpen
  await Future<void>.delayed(const Duration(milliseconds: 350));

  // 4. Trial call succeeds -> breaker recovers back to Closed
  gatewayHealthy = true;
  final receipt = await breaker.executeAsync(
    chargePayment,
    timeout: const Duration(seconds: 5),
  );
  print('Recovered! Result: $receipt');

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}
```

Output:

```txt
[System][Termination] Actor AskTemp_PaymentGatewayBreaker<NIL, 1> terminated (StoppedGracefully).
Call failed: Bad state: Payment gateway 503 (attempt #1)
[CircuitBreaker] PaymentGatewayBreaker<NIL, 0>: closed -> open
[StateChange] closed -> open
[System][Termination] Actor AskTemp_PaymentGatewayBreaker<NIL, 2> terminated (StoppedGracefully).
Call failed: Bad state: Payment gateway 503 (attempt #2)
[System][Termination] Actor AskTemp_PaymentGatewayBreaker<NIL, 3> terminated (StoppedGracefully).
Fast-failed: CircuitBreakerOpenException(PaymentGatewayBreaker is OPEN; retry after 0:00:00.297762)
[CircuitBreaker] PaymentGatewayBreaker<NIL, 0>: open -> halfOpen
[StateChange] open -> halfOpen
[CircuitBreaker] PaymentGatewayBreaker<NIL, 0>: halfOpen -> closed
[StateChange] halfOpen -> closed
[System][Termination] Actor AskTemp_PaymentGatewayBreaker<NIL, 4> terminated (StoppedGracefully).
Recovered! Result: RECEIPT-#3
[System][Termination] Actor PaymentGatewayBreaker<NIL, 0> terminated (ForcefullyStopped(manual)).
```

### Rate Limiting & Throttling (`spawnThrottler`)

`spawnThrottler` wraps any `ActorRef<Msg>` in a rate-limiting proxy that caps delivery to at most `maxMessages` per `perDuration` window. It protects downstream workers (notification gateways, telemetry batchers, UI renderers) from message bursts without changing the target actor's protocol:

- **Burst Pacing:** Messages up to `maxMessages` are forwarded immediately; excess messages are queued and drained smoothly across subsequent time windows.
- **Bounded Buffer & Overflow Policies:** Configure `bufferCapacity` and choose how excess load is handled via `ThrottleOverflowPolicy` (`dropNew`, `dropOldest`, or `throwError`).
- **Automatic Lifecycle Cleanup:** Watches `target` via DeathWatch and automatically stops itself (cancelling any pending refill timers) when the target or parent actor terminates.

[example/throttler.dart](https://github.com/mezoni/actor_runtime/blob/main/example/throttler.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/throttler.dart';

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  // Target worker simulating an SMS/Push gateway with a strict rate limit
  final notificationWorker = system.spawn<String>('NotificationGateway', (ctx) {
    return Behavior((notification) {
      final elapsed = ctx.system.now.inMilliseconds;
      print('[+${elapsed.toString().padLeft(3)} ms] Dispatched: $notification');
      return Behavior.same();
    });
  });

  // Rate limit: allow at most 2 notifications every 100ms
  final throttledGateway = system.spawnThrottler<String>(
    'NotificationRateLimiter',
    target: notificationWorker,
    maxMessages: 2,
    perDuration: const Duration(milliseconds: 100),
    bufferCapacity: 10,
  );

  // Wave 1 (t = 0ms): Burst 5 notifications
  // - #1, #2 dispatch immediately (~0ms)
  // - #3, #4 dispatch at ~100ms
  // - #5 dispatches at ~200ms
  print('--- Wave 1: Burst of 5 ---');
  for (var i = 1; i <= 5; i++) {
    system.send(throttledGateway, 'Wave 1 - Push #$i');
  }

  // Wait 350ms so the queue drains completely and tokens replenish
  await Future<void>.delayed(const Duration(milliseconds: 350));

  // Wave 2 (t = ~350ms): After an idle pause, quota is full again—
  // the first 2 messages dispatch immediately without waiting
  print('\n--- Wave 2: After idle pause ---');
  for (var i = 1; i <= 3; i++) {
    system.send(throttledGateway, 'Wave 2 - Push #$i');
  }

  await Future<void>.delayed(const Duration(milliseconds: 200));
  system.terminateAll();
}
```

Output:

```txt
--- Wave 1: Burst of 5 ---
[+ 23 ms] Dispatched: Wave 1 - Push #1
[+ 24 ms] Dispatched: Wave 1 - Push #2
[+129 ms] Dispatched: Wave 1 - Push #3
[+129 ms] Dispatched: Wave 1 - Push #4
[+230 ms] Dispatched: Wave 1 - Push #5

--- Wave 2: After idle pause ---
[+371 ms] Dispatched: Wave 2 - Push #1
[+472 ms] Dispatched: Wave 2 - Push #2
[+472 ms] Dispatched: Wave 2 - Push #3
  [System][Termination] Actor NotificationGateway<NIL, 0> terminated (ForcefullyStopped(manual)).
  [System][Termination] Actor NotificationRateLimiter<NIL, 1> terminated (ForcefullyStopped(manual)).
  [System][DeadLetter] _TargetStopped for NotificationRateLimiter<NIL, 1> dropped (reason: actor stopped).
```

### Supervision & Fault Tolerance (`spawnSupervised`)

In a standard actor (`system.spawn`), an unhandled exception terminates the actor permanently—any subsequent messages sent to its `ActorRef` end up in `DeadLetters` unless callers manually watch and rewire references.

`spawnSupervised` solves this by wrapping a child actor behind a transparent supervisor proxy that preserves a **single, stable `ActorRef<Msg>`** across crashes and restarts:

- **`RestartStrategy`:** Immediately respawns the crashed child while keeping the external `ActorRef` valid, optionally enforcing a sliding-window rate limit (`maxRestarts` within `withinTimeRange`) tracked on the deterministic `Scheduler.now` clock.
- **`BackoffRestartStrategy`:** Delays restarts with exponential backoff and random jitter (`minBackoff`, `maxBackoff`, `randomFactor`), buffering incoming messages (including `ask` requests) in a bounded `StashBuffer` and replaying them in FIFO order once the new child generation starts.
- **`StopStrategy` & `EscalateStrategy`:** Either terminates the supervisor permanently (`StopStrategy`) or rethrows the uncaught child exception so a parent supervisor can restart an entire subtree (`EscalateStrategy`).

[example/supervision.dart](https://github.com/mezoni/actor_runtime/blob/main/example/supervision.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/supervision.dart';

sealed class DbMsg {}

final class QueryUser extends DbMsg implements Ask<DbMsg, String> {
  final String userId;

  QueryUser(this.userId);
}

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  var dbConnectionHealthy = false;
  var bootCount = 0;

  // Transparently supervised DB worker with Exponential Backoff
  final dbWorker = system.spawnSupervised<DbMsg>(
    'DbConnection',
    strategy: const BackoffRestartStrategy(
      minBackoff: Duration(milliseconds: 50),
      maxBackoff: Duration(milliseconds: 400),
      randomFactor: 0.0,
      maxRestarts: 4,
    ),
    (ctx) {
      bootCount++;
      final instanceId = bootCount;
      print('[DbWorker #$instanceId] Booted (healthy=$dbConnectionHealthy)');

      return Behavior((msg) {
        final env = ctx.envelope;
        switch (msg) {
          case QueryUser(:final userId):
            if (!dbConnectionHealthy) {
              throw StateError('DB socket refused on attempt #$instanceId');
            }
            env.reply(msg, 'Profile($userId) from worker #$instanceId');
            return Behavior.same();
        }
      });
    },
  );

  // 1. First query crashes worker #1 -> ask times out, supervisor enters 50ms backoff
  try {
    await system.askAsync(
      dbWorker,
      QueryUser('user_1'),
      timeout: const Duration(milliseconds: 30),
    );
  } on TimeoutException {
    print('[Client] Query user_1 timed out while DB crashed');
  }

  // 2. Second query arrives DURING backoff -> stashed in StashBuffer
  final user2Future = system.askAsync(
    dbWorker,
    QueryUser('user_2'),
    timeout: const Duration(milliseconds: 200),
  );

  // 3. Simulate DB coming back online before backoff timer fires
  dbConnectionHealthy = true;

  // 4. Worker #2 boots after 50ms, processes stashed query, and replies to client!
  final profile = await user2Future;
  print('[Client] Received: $profile');

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}
```

Output:

```txt
[DbWorker #1] Booted (healthy=false)
  [System][Termination] Actor DbConnection-1<NIL, 1> terminated (Crashed(Bad state: DB socket refused on attempt #1)).
  [Supervisor][BackoffRestart] DbConnection<NIL, 0> scheduling restart #1 for DbConnection in 0:00:00.050000.
  [System][Termination] Actor AskTemp_DbConnection<NIL, 2> terminated (ForcefullyStopped(idleTimeout)).
[Client] Query user_1 timed out while DB crashed
[DbWorker #2] Booted (healthy=true)
  [System][Termination] Actor AskTemp_DbConnection<NIL, 3> terminated (StoppedGracefully).
[Client] Received: Profile(user_2) from worker #2
  [System][Termination] Actor DbConnection-2<NIL, 4> terminated (ForcefullyStopped(parentStopped)).
  [System][Termination] Actor DbConnection<NIL, 0> terminated (ForcefullyStopped(manual)).
```

### Routers & Worker Pools (`spawnPool` & `spawnGroup`)

When a single actor becomes a bottleneck—or when you want to partition state by key without locks—a router distributes incoming messages across multiple worker actors behind a single `ActorRef<Msg>`:

- **Managed Worker Pools (`spawnPool`):** Spawns and supervises `poolSize` child workers automatically. If a worker crashes with an unhandled exception, the pool respawns a fresh replacement in that slot (`restartCrashedWorkers: true`) while callers continue sending to the same router `ActorRef`.
- **Standalone Groups (`spawnGroup`):** Routes messages across pre-existing actors (`routees`) and watches them via DeathWatch, automatically removing terminated workers from the active rotation.
- **Built-In Routing Strategies:**
  - `RoundRobinRouting` — distributes messages evenly in circular order.
  - `ConsistentHashRouting` — routes messages with the same key (e.g., `customerId` or `roomId`) to the exact same worker so each shard can maintain local state safely.
  - `BroadcastRouting` — delivers every message to all active workers at once (e.g., config reloads or cache invalidation).
  - `RandomRouting` — picks an active worker uniformly at random.

[example/routers.dart](https://github.com/mezoni/actor_runtime/blob/main/example/routers.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/routers.dart';

sealed class TaskMsg {}

final class ProcessOrder extends TaskMsg {
  final String customerId;
  final String item;
  ProcessOrder(this.customerId, this.item);
}

final class ReloadConfig extends TaskMsg {}

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  // 1. ConsistentHash Pool: orders from the same customer ALWAYS go to the same worker
  final orderPool = system.spawnPool<TaskMsg>(
    'OrderShardPool',
    poolSize: 3,
    strategy: ConsistentHashRouting((msg) {
      if (msg is ProcessOrder) return msg.customerId;
      return 0;
    }),
    workerFactory: (ctx, index) {
      final processedByShard = <String>[];
      return Behavior((msg) {
        switch (msg) {
          case ProcessOrder(:final customerId, :final item):
            if (item == 'poison_pill') {
              throw StateError('Corrupted item on worker-$index!');
            }
            processedByShard.add('$customerId:$item');
            print(
              '[Worker-$index] Handled $item for $customerId (history: ${processedByShard.length})',
            );
            return Behavior.same();

          case ReloadConfig():
            print('[Worker-$index] Config reloaded.');
            return Behavior.same();
        }
      });
    },
  );

  // All orders for 'alice' hit the exact same shard; 'bob' hits another
  system.send(orderPool, ProcessOrder('alice', 'Book'));
  system.send(orderPool, ProcessOrder('bob', 'Laptop'));
  system.send(orderPool, ProcessOrder('alice', 'Pen'));

  // Trigger a crash on one worker -> pool automatically respawns it!
  system.send(orderPool, ProcessOrder('charlie', 'poison_pill'));

  await Future<void>.delayed(const Duration(milliseconds: 50));

  // Send another order for 'charlie' -> handled by the newly respawned worker!
  system.send(orderPool, ProcessOrder('charlie', 'Monitor'));

  await Future<void>.delayed(const Duration(milliseconds: 50));

  // 2. Broadcast Group: send a control command to a group of standalone workers
  final auditA = system.spawn<TaskMsg>('AuditA', (ctx) {
    return Behavior((msg) {
      if (msg is ReloadConfig) print('[AuditA] Config reloaded');
      return Behavior.same();
    });
  });
  final auditB = system.spawn<TaskMsg>('AuditB', (ctx) {
    return Behavior((msg) {
      if (msg is ReloadConfig) print('[AuditB] Config reloaded');
      return Behavior.same();
    });
  });

  final auditGroup = system.spawnGroup<TaskMsg>(
    'AuditBroadcastGroup',
    routees: [auditA, auditB],
    strategy: const BroadcastRouting(),
  );
  system.send(auditGroup, ReloadConfig());

  await Future<void>.delayed(const Duration(milliseconds: 200));
  system.terminateAll();
}
```

Output:

```txt
[Worker-0] Handled Book for alice (history: 1)
[Worker-1] Handled Laptop for bob (history: 1)
[Worker-0] Handled Pen for alice (history: 2)
  [System][Termination] Actor worker-1-1<NIL, 2> terminated (Crashed(Bad state: Corrupted item on worker-1!)).
[Worker-1] Handled Monitor for charlie (history: 1)
[AuditA] Config reloaded
[AuditB] Config reloaded
  [System][Termination] Actor worker-0-1<NIL, 1> terminated (ForcefullyStopped(parentStopped)).
  [System][Termination] Actor worker-2-1<NIL, 3> terminated (ForcefullyStopped(parentStopped)).
  [System][Termination] Actor worker-1-2<NIL, 4> terminated (ForcefullyStopped(parentStopped)).
  [System][Termination] Actor OrderShardPool<NIL, 0> terminated (ForcefullyStopped(manual)).
  [System][Termination] Actor AuditA<NIL, 5> terminated (ForcefullyStopped(manual)).
  [System][Termination] Actor AuditB<NIL, 6> terminated (ForcefullyStopped(manual)).
  [System][Termination] Actor AuditBroadcastGroup<NIL, 7> terminated (ForcefullyStopped(manual)).
  [System][DeadLetter] ActorTerminated<TaskMsg> for AuditBroadcastGroup<NIL, 7> dropped (reason: actor stopped).
  [System][DeadLetter] ActorTerminated<TaskMsg> for AuditBroadcastGroup<NIL, 7> dropped (reason: actor stopped).
```

### Event Sourcing & Persistence (`spawnEventSourced`)

`spawnEventSourced` (and `createEventSourcedBehavior`) enables actors to persist every state transition as an immutable sequence of domain events in an `EventJournal`. When paired with `spawnSupervised`, a crashed actor automatically recovers its exact state on restart by loading the latest `StateSnapshot` and replaying subsequent events:

- **Declarative Command Effects (`Effect`):** Your `commandHandler` stays pure and returns `Effect.persist(event)`, `Effect.persistAll(events)`, `Effect.none()`, or `Effect.stop()` with optional `thenRun` side-effect callbacks (such as responding to the caller via `cmd.reply(ctx, ...)`).
- **Automatic Snapshots & Fast Replay:** Configure `snapshotEvery` to checkpoint `StateSnapshot` records automatically, minimizing replay time on startup or after a crash.
- **Built-In Causal Audit Trail:** Every `PersistedEnvelope` records its monotonic `Scheduler.now` timestamp alongside the triggering `ActorEvent` metadata (`causalEvent`), giving you end-to-end traceability out of the box.

[example/persistence.dart](https://github.com/mezoni/actor_runtime/blob/main/example/persistence.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/persistence.dart';
import 'package:actor_runtime/extensions/supervision.dart';

sealed class AccountCmd {}

final class Deposit extends AccountCmd {
  final int amount;

  Deposit(this.amount);
}

final class Withdraw extends AccountCmd implements Ask<AccountCmd, String> {
  final int amount;

  Withdraw(this.amount);
}

final class SimulateCrash extends AccountCmd {}

final class GetBalance extends AccountCmd implements Ask<AccountCmd, int> {}

sealed class AccountEvent {}

final class Deposited extends AccountEvent {
  final int amount;
  Deposited(this.amount);

  @override
  String toString() {
    return 'Deposited(+$amount)';
  }
}

final class Withdrawn extends AccountEvent {
  final int amount;
  Withdrawn(this.amount);

  @override
  String toString() {
    return 'Withdrawn(-$amount)';
  }
}

final class AccountState {
  final int balance;

  AccountState(this.balance);
}

Behavior<AccountCmd> createBankAccount(
  ActorContext<AccountCmd> ctx,
  String accountId,
  EventJournal journal,
) {
  return createEventSourcedBehavior<AccountCmd, AccountEvent, AccountState>(
    ctx,
    persistenceId: accountId,
    journal: journal,
    emptyState: AccountState(0),
    snapshotEvery: 3,
    onRecoveryCompleted: (state) {
      print(
          '[Account:$accountId] Recovered state -> balance = ${state.balance}');
    },
    commandHandler: (ctx, state, cmd) {
      final env = ctx.envelope;
      switch (cmd) {
        case Deposit(:final amount):
          return Effect.persist(Deposited(amount));

        case Withdraw(:final amount):
          if (state.balance < amount) {
            return Effect.none(
              thenRun: (_) => env.reply(cmd, 'Rejected: insufficient funds'),
            );
          }
          return Effect.persist(
            Withdrawn(amount),
            thenRun: (newState) =>
                env.reply(cmd, 'Approved: new balance = ${newState.balance}'),
          );

        case SimulateCrash():
          throw StateError('Hardware memory fault!');

        case GetBalance():
          return Effect.none(
            thenRun: (s) => env.reply(cmd, s.balance),
          );
      }
    },
    eventHandler: (state, event) {
      return switch (event) {
        Deposited(:final amount) => AccountState(state.balance + amount),
        Withdrawn(:final amount) => AccountState(state.balance - amount),
      };
    },
  );
}

Future<void> main() async {
  final journal = InMemoryEventJournal();
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  // Wrap the Event-Sourced actor in a Supervisor so crashes trigger automatic recovery
  final account = system.spawnSupervised<AccountCmd>(
    'acc-42',
    strategy: const RestartStrategy(),
    (ctx) => createBankAccount(ctx, 'acc-42', journal),
  );

  system.send(account, Deposit(500));
  system.send(account, Deposit(250));

  final withdrawReply = await system.askAsync(
    account,
    Withdraw(100),
    timeout: const Duration(seconds: 5),
  );
  print('[Client] $withdrawReply');

  // Crash the actor! Supervisor will respawn it and replay events from the journal.
  system.send(account, SimulateCrash());
  await Future<void>.delayed(const Duration(milliseconds: 30));

  // Verify that the recovered balance is still 650 (500 + 250 - 100)
  final balanceAfterCrash = await system.askAsync(
    account,
    GetBalance(),
    timeout: const Duration(seconds: 5),
  );
  print('[Client] Balance after crash & recovery = $balanceAfterCrash');

  print('\n=== AUDIT LOG WITH CAUSAL EVENT IDS ===');
  for (final entry in journal.inspect<AccountEvent>('acc-42')) {
    print('  $entry');
  }

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}
```

Output:

```txt
[Account:acc-42] Recovered state -> balance = 0
  [System][Termination] Actor AskTemp_acc-42<NIL, 2> terminated (StoppedGracefully).
[Client] Approved: new balance = 650
  [System][Termination] Actor acc-42-1<NIL, 1> terminated (Crashed(Bad state: Hardware memory fault!)).
  [Supervisor][Restart] acc-42<NIL, 0> restarting acc-42 immediately after crash.
[Account:acc-42] Recovered state -> balance = 650
  [System][Termination] Actor AskTemp_acc-42<NIL, 4> terminated (StoppedGracefully).
[Client] Balance after crash & recovery = 650

=== AUDIT LOG WITH CAUSAL EVENT IDS ===
  PersistedEnvelope(acc-42#1: Deposited(+500), causal=NIL)
  PersistedEnvelope(acc-42#2: Deposited(+250), causal=NIL)
  PersistedEnvelope(acc-42#3: Withdrawn(-100), causal=NIL)
  [System][Termination] Actor acc-42-2<NIL, 3> terminated (ForcefullyStopped(parentStopped)).
  [System][Termination] Actor acc-42<NIL, 0> terminated (ForcefullyStopped(manual)).
```

### Distributed Workflows & Sagas (`runSaga` & `startSaga`)

When a business workflow spans multiple actors or external services (such as reserving inventory, charging a card, and booking delivery), a failure halfway through requires rolling back earlier steps. `runSaga` (and `ActorContext.startSaga` inside a `Behavior`) spawns a short-lived coordinator actor to orchestrate the workflow safely:

- **Sequential Execution & State Threading:** Each `SagaStep` receives the context produced by the previous step (`TContext`) and advances the workflow only upon success.
- **Automatic Reverse-Order Compensation:** If any step throws synchronously or fails asynchronously, the coordinator executes the `compensate` handlers of all previously completed steps in strict reverse order and reports both `compensatedSteps` and any `compensationErrors` via `SagaCompensated`.
- **Non-Blocking Actor & Async APIs:** External callers can `await system.runSaga(...)` with a configurable `timeout`, while parent actors can call `ctx.startSaga(...)` to receive the `SagaResult` directly in their mailbox without blocking.

[example/saga.dart](https://github.com/mezoni/actor_runtime/blob/main/example/saga.dart)

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/saga.dart';

final class CheckoutData {
  final String orderId;
  final bool stockReserved;
  final bool paymentCharged;
  final String? trackingId;

  const CheckoutData({
    required this.orderId,
    this.stockReserved = false,
    this.paymentCharged = false,
    this.trackingId,
  });
}

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  final result = await system.runSaga<CheckoutData>(
    'CheckoutSaga',
    initialData: const CheckoutData(orderId: 'ORD-777'),
    steps: [
      // Step 1: Reserve inventory
      SagaStep(
        name: 'ReserveInventory',
        action: (ctx, data) async {
          print('[Step 1] Reserving items for ${data.orderId}');
          return CheckoutData(orderId: data.orderId, stockReserved: true);
        },
        compensate: (ctx, data) async {
          print(
              '[Rollback 1] Released inventory reservation for ${data.orderId}');
        },
      ),
      // Step 2: Charge payment
      SagaStep(
        name: 'ChargePayment',
        action: (ctx, data) async {
          print('[Step 2] Charging credit card for ${data.orderId}');
          return CheckoutData(
            orderId: data.orderId,
            stockReserved: data.stockReserved,
            paymentCharged: true,
          );
        },
        compensate: (ctx, data) async {
          print('[Rollback 2] Refunded credit card for ${data.orderId}');
        },
      ),
      // Step 3: Schedule delivery (fails -> triggers Rollback 2 -> Rollback 1!)
      SagaStep(
        name: 'ScheduleDelivery',
        action: (ctx, data) async {
          throw StateError('Courier API offline');
        },
      ),
    ],
  );

  switch (result) {
    case SagaCompleted(:final data):
      print('Order completed! Tracking: ${data.trackingId}');
    case SagaCompensated(:final failedStep, :final error):
      print('Order rolled back because "$failedStep" failed: $error');
  }

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}
```

Output:

```txt
  [Saga][Step] CheckoutSaga<NIL, 0> executing step 1/3: "ReserveInventory".
[Step 1] Reserving items for ORD-777
  [Saga][Step] CheckoutSaga<NIL, 0> executing step 2/3: "ChargePayment".
[Step 2] Charging credit card for ORD-777
  [Saga][Step] CheckoutSaga<NIL, 0> executing step 3/3: "ScheduleDelivery".
  [Saga][StepFailed] CheckoutSaga<NIL, 0> failed at step "ScheduleDelivery"
  [Saga][Compensation] CheckoutSaga<NIL, 0> compensating step "ChargePayment".
[Rollback 2] Refunded credit card for ORD-777
  [Saga][Compensation] CheckoutSaga<NIL, 0> compensating step "ReserveInventory".
[Rollback 1] Released inventory reservation for ORD-777
  [System][Termination] Actor CheckoutSaga<NIL, 0> terminated (StoppedGracefully).
Order rolled back because "ScheduleDelivery" failed: Bad state: Courier API offline
```

### Location-Transparent Remoting & Pluggable Transports (`ActorNode`)

`ActorNode` extends location transparency across processes and network hosts over a pluggable **`RemoteTransport`** abstraction (`lib/extensions/remote.dart`). Callers interact with remote actors through a standard typed `ActorRef<Msg>`—using `send`, `ask`, or `askAsync`—without knowing whether the target lives locally or on another machine, and without coupling actor logic to a specific wire protocol:

- **Pluggable Transport Architecture (`RemoteTransport` & `RemoteSession`):** `ActorNode` (`lib/extensions/remote.dart`) is completely decoupled from `dart:io` sockets. Swap transports with a single parameter:
  - **`WebSocketTransport` (`lib/extensions/websocket_transport.dart`):** Production-ready `dart:io` HTTP/WebSocket transport (`node.listen('127.0.0.1:0')` / `node.remoteRef('ws://...', 'greeter')`) supporting both text (`String`) and binary (`List<int>`) frames for cross-process and cross-host communication.
  - **`InMemoryTransport` (`lib/extensions/in_memory_transport.dart`):** Pure-Dart virtual transport backed by `InMemoryNetwork` for fast, deterministic multi-node tests (`ActorTestKit`) and Web/Wasm environments without OS port contention.
  - **Custom Transports:** Implement `RemoteTransport` and `RemoteSession` to plug in raw TCP, gRPC streams, or browser WebSockets without changing any actor or routing code.
- **Expose & Connect (`listen`, `expose`, & `remoteRef`):** Bind an `ActorNode` to any transport endpoint, publish local actors under named string paths (`node.expose('greeter', ref)`), and obtain typed proxy references from any peer (`node.remoteRef(endpoint, 'greeter')`).
- **Automatic Request-Reply & Error Bridging:** Messages mixing in `MessageEnvelope` automatically wire ephemeral `DeathWatch`-bound reply bridges (`RemoteReplyBridge` / `InboundReplyBridge`) that serialize `AskSuccess` and `AskFailure` results across the wire—propagating both `null`/`void` responses and `msg.replyError(...)` failures (surfaced on the caller as `ActorException`), as well as caller-side `timeout` cancellation.
- **Type-Safe Serialization & Pluggable Wire Codecs (`lib/extensions/type_registry.dart`):** Register `TypedSerializer` adapters in `TypeRegistry` once to convert domain messages into JSON-compatible maps (with built-in support for `null`, Dart primitives, `Duration`, `DateTime`, and `AskReply`, shared with persistence journals). Pair the registry with any `Codec<Object?, Object?>` (such as `dart:convert`'s `json` for text frames or `json.fuse(utf8)` / MessagePack for binary frames) to encode and decode frames across nodes without coupling domain models to a specific wire format.

[example/remote.dart](https://github.com/mezoni/actor_runtime/blob/main/example/remote.dart)

```dart
import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/remote.dart';
import 'package:actor_runtime/extensions/type_registry.dart';
import 'package:actor_runtime/extensions/websocket_transport.dart';

sealed class GreeterMsg {}

final class Greet extends GreeterMsg implements Ask<GreeterMsg, String> {
  final String name;
  final Duration delay;

  Greet(
    this.name, {
    this.delay = Duration.zero,
  });
}

final class _SendDelayedReply extends GreeterMsg {
  final String text;
  final Greet request;

  _SendDelayedReply(this.text, this.request);
}

TypeRegistry _buildRegistry() {
  return TypeRegistry()
    ..register<Greet>(
      TypedSerializer<Greet>(
        typeKey: 'Greet',
        toJson: (msg) => {
          'name': msg.name,
          'delayMs': msg.delay.inMilliseconds,
        },
        fromJson: (json) => Greet(
          json['name'] as String,
          delay: Duration(milliseconds: (json['delayMs'] as int?) ?? 0),
        ),
      ),
    );
}

Future<void> _runScenario({
  required String label,
  required RemoteTransport serverTransport,
  required RemoteTransport clientTransport,
  required Codec<Object?, Object?> codec,
  required String bindEndpoint,
  required String Function(String bound) toClientUrl,
}) async {
  print('=== $label ===');
  final registry = _buildRegistry();
  final serverSystem = ActorSystem();
  final clientSystem = ActorSystem();
  serverSystem.logger.listen((msg) => print('[Server] $msg'));
  clientSystem.logger.listen((msg) => print('[Client] $msg'));

  final serverNode = ActorNode(
    system: serverSystem,
    registry: registry,
    transport: serverTransport,
    codec: codec,
  );
  final bound = await serverNode.listen(bindEndpoint);
  final targetUrl = toClientUrl(bound);

  final greeter = serverSystem.spawn<GreeterMsg>('Greeter', (ctx) {
    return Behavior((msg) {
      final env = ctx.envelope;
      switch (msg) {
        case Greet(:final name, :final delay):
          final text = 'Hello, $name! (from $bound)';
          if (name.trim().isEmpty) {
            env.replyError(msg, ArgumentError('Name must not be empty'));
            return Behavior.same();
          }
          if (delay > Duration.zero) {
            ctx.scheduleSelf(_SendDelayedReply(text, msg), delay);
          } else {
            env.reply(msg, text);
          }
          return Behavior.same();

        case _SendDelayedReply(:final text, :final request):
          env.reply(request, text);
          return Behavior.same();
      }
    });
  });
  serverNode.expose('greeter', greeter);

  final clientNode = ActorNode(
    system: clientSystem,
    registry: registry,
    transport: clientTransport,
    codec: codec,
  );
  final remoteGreeter = clientNode.remoteRef<GreeterMsg>(
    targetUrl,
    'greeter',
  );

  // 1. Standard request-reply
  final reply = await clientSystem.askAsync(
    remoteGreeter,
    Greet('Alice'),
    timeout: const Duration(seconds: 5),
  );
  print('Remote reply: $reply');

  // 2. Request with caller-side timeout
  try {
    await clientSystem.askAsync(
      remoteGreeter,
      Greet('Bob', delay: const Duration(seconds: 3)),
      timeout: const Duration(milliseconds: 200),
    );
  } on TimeoutException catch (e) {
    print('Remote request timed out: $e');
  }

  // 3. Request failing with a typed business error via replyError
  try {
    await clientSystem.askAsync(
      remoteGreeter,
      Greet('   '),
      timeout: const Duration(seconds: 5),
    );
  } on ActorException catch (err) {
    print('Remote business error: $err');
  }

  await Future<void>.delayed(const Duration(milliseconds: 200));

  await clientNode.close();
  await serverNode.close();

  await Future<void>.delayed(const Duration(milliseconds: 200));
  clientSystem.terminateAll();
  serverSystem.terminateAll();
}

Future<void> main() async {
  // Step 1: Run over pure-Dart InMemoryTransport with JSON text codec
  final virtualNet = InMemoryNetwork();

  await _runScenario(
    label: 'Step 1: InMemoryTransport (JSON String)',
    serverTransport: InMemoryTransport(network: virtualNet),
    clientTransport: InMemoryTransport(network: virtualNet),
    codec: json,
    bindEndpoint: 'inmem://greeter-host:0',
    toClientUrl: (bound) => bound,
  );

  print('');

  // Step 2: Run over real WebSocketTransport with binary codec (List<int>)
  await _runScenario(
    label: 'Step 2: WebSocketTransport (Binary UTF-8 JSON)',
    serverTransport: WebSocketTransport(),
    clientTransport: WebSocketTransport(),
    codec: json.fuse(utf8),
    bindEndpoint: '${InternetAddress.loopbackIPv4.address}:0',
    toClientUrl: (bound) => 'ws://$bound',
  );
}
```

Output:

```txt
=== Step 1: InMemoryTransport (JSON String) ===
[Server] [System][Termination] Actor InboundReplyBridge#_reply_1<NIL, 2> terminated (StoppedGracefully).
[Client] [System][Termination] Actor RemoteReplyBridge#_reply_1<NIL, 3> terminated (StoppedGracefully).
[Client] [System][Termination] Actor AskTemp_remote(greeter@inmem://greeter-host:40001)<NIL, 2> terminated (StoppedGracefully).
Remote reply: Hello, Alice! (from inmem://greeter-host:40001)
[Client] [System][Termination] Actor AskTemp_remote(greeter@inmem://greeter-host:40001)<NIL, 4> terminated (ForcefullyStopped(idleTimeout)).
Remote request timed out: TimeoutException: Actor remote(greeter@inmem://greeter-host:40001)<NIL, 1> did not respond within 0:00:00.200000
[Client] [System][Termination] Actor RemoteReplyBridge#_reply_2<NIL, 5> terminated (StoppedGracefully).
[Server] [System][Termination] Actor InboundReplyBridge#_reply_3<NIL, 4> terminated (StoppedGracefully).
[Client] [System][Termination] Actor RemoteReplyBridge#_reply_3<NIL, 7> terminated (StoppedGracefully).
[Client] [System][Termination] Actor AskTemp_remote(greeter@inmem://greeter-host:40001)<NIL, 6> terminated (StoppedGracefully).
Remote business error: ActorException: Invalid argument(s): Name must not be empty
[Client] [System][Termination] Actor remote(greeter@inmem://greeter-host:40001)<NIL, 1> terminated (ForcefullyStopped(manual)).
[Client] [System][Termination] Actor ActorNodeCoordinator<NIL, 0> terminated (ForcefullyStopped(manual)).
[Server] [System][Termination] Actor InboundReplyBridge#_reply_2<NIL, 3> terminated (ForcefullyStopped(manual)).
[Server] [System][Termination] Actor ActorNodeCoordinator<NIL, 0> terminated (ForcefullyStopped(manual)).
[Server] [System][Termination] Actor Greeter<NIL, 1> terminated (ForcefullyStopped(manual)).

=== Step 2: WebSocketTransport (Binary UTF-8 JSON) ===
[Server] [System][Termination] Actor InboundReplyBridge#_reply_1<NIL, 2> terminated (StoppedGracefully).
[Client] [System][Termination] Actor RemoteReplyBridge#_reply_1<NIL, 3> terminated (StoppedGracefully).
[Client] [System][Termination] Actor AskTemp_remote(greeter@ws://127.0.0.1:46525)<NIL, 2> terminated (StoppedGracefully).
Remote reply: Hello, Alice! (from 127.0.0.1:46525)
[Client] [System][Termination] Actor AskTemp_remote(greeter@ws://127.0.0.1:46525)<NIL, 4> terminated (ForcefullyStopped(idleTimeout)).
Remote request timed out: TimeoutException: Actor remote(greeter@ws://127.0.0.1:46525)<NIL, 1> did not respond within 0:00:00.200000
[Client] [System][Termination] Actor RemoteReplyBridge#_reply_2<NIL, 5> terminated (StoppedGracefully).
[Server] [System][Termination] Actor InboundReplyBridge#_reply_3<NIL, 4> terminated (StoppedGracefully).
[Client] [System][Termination] Actor RemoteReplyBridge#_reply_3<NIL, 7> terminated (StoppedGracefully).
[Client] [System][Termination] Actor AskTemp_remote(greeter@ws://127.0.0.1:46525)<NIL, 6> terminated (StoppedGracefully).
Remote business error: ActorException: Invalid argument(s): Name must not be empty
[Client] [System][Termination] Actor remote(greeter@ws://127.0.0.1:46525)<NIL, 1> terminated (ForcefullyStopped(manual)).
[Client] [System][Termination] Actor ActorNodeCoordinator<NIL, 0> terminated (ForcefullyStopped(manual)).
[Server] [System][Termination] Actor InboundReplyBridge#_reply_2<NIL, 3> terminated (ForcefullyStopped(manual)).
[Server] [System][Termination] Actor ActorNodeCoordinator<NIL, 0> terminated (ForcefullyStopped(manual)).
[Server] [System][Termination] Actor Greeter<NIL, 1> terminated (ForcefullyStopped(manual)).
```
