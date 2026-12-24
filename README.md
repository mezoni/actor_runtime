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

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';

// 1. Message protocols.
sealed class AirlineMsg {}

final class CheckSeatsRequest extends AirlineMsg {
  final String correlationId;
  final String flightNumber;
  final ActorRef<OrderMsg> replyTo;

  CheckSeatsRequest({
    required this.correlationId,
    required this.flightNumber,
    required this.replyTo,
  });
}

sealed class OrderMsg {}

final class CreateOrder extends OrderMsg {
  final String orderId;
  final String flightNumber;

  CreateOrder({required this.orderId, required this.flightNumber});
}

final class SeatsAvailabilityReply extends OrderMsg {
  final String correlationId;
  final bool available;

  SeatsAvailabilityReply({
    required this.correlationId,
    required this.available,
  });
}

// 2. Functional behaviors.

Behavior<AirlineMsg> airlineBehavior(
  ActorContext<AirlineMsg> ctx,
  Map<String, int> seatsByFlight,
) {
  return Behavior((msg) {
    switch (msg) {
      case CheckSeatsRequest(
          :final correlationId,
          :final flightNumber,
          :final replyTo,
        ):
        final seats = seatsByFlight[flightNumber] ?? 0;
        final available = seats > 0;
        ctx.system.log(
          '[Airline] Flight $flightNumber ($correlationId): seats=$seats -> available=$available',
        );

        ctx.send(
          replyTo,
          SeatsAvailabilityReply(
            correlationId: correlationId,
            available: available,
          ),
        );

        if (available) {
          final updatedSeats = Map<String, int>.of(seatsByFlight)
            ..[flightNumber] = seats - 1;
          return airlineBehavior(ctx, updatedSeats);
        }
        return Behavior.same();
    }
  });
}

/// Order service behavior tracking in-flight requests in an immutable map
/// keyed by `correlationId`.
Behavior<OrderMsg> orderServiceBehavior(
  ActorContext<OrderMsg> ctx, {
  required ActorRef<AirlineMsg> airline,
  Map<String, String> pendingOrders = const {},
}) {
  return Behavior((msg) {
    switch (msg) {
      case CreateOrder(:final orderId, :final flightNumber):
        final correlationId = 'req-$orderId';
        ctx.system
            .log('[Orders] Checking flight $flightNumber ($correlationId)...');

        ctx.send(
          airline,
          CheckSeatsRequest(
            correlationId: correlationId,
            flightNumber: flightNumber,
            replyTo: ctx.self,
          ),
        );

        return orderServiceBehavior(
          ctx,
          airline: airline,
          pendingOrders: {...pendingOrders, correlationId: flightNumber},
        );

      case SeatsAvailabilityReply(:final correlationId, :final available):
        final flight = pendingOrders[correlationId];
        if (flight == null) {
          return Behavior.ignored();
        }

        final status = available ? 'CONFIRMED' : 'REJECTED (no seats)';
        ctx.system.log('[Orders] Order $correlationId for $flight -> $status');

        final updated = Map<String, String>.of(pendingOrders)
          ..remove(correlationId);
        return orderServiceBehavior(
          ctx,
          airline: airline,
          pendingOrders: updated,
        );
    }
  });
}

/// Demonstrates the Request-Reply pattern using `replyTo` and `correlationId`
/// between two functional actors.
Future<void> main() async {
  final system = ActorSystem(onLog: print);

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

  await Future<void>.delayed(const Duration(milliseconds: 100));
  system.terminateAll();
}
```

Output:

```txt
[Orders] Checking flight SU-100 (req-abc-123)...
[Orders] Checking flight SU-100 (req-def-456)...
[Orders] Checking flight SU-200 (req-xyz-789)...
[Airline] Flight SU-100 (req-abc-123): seats=1 -> available=true
[Airline] Flight SU-100 (req-def-456): seats=0 -> available=false
[Airline] Flight SU-200 (req-xyz-789): seats=0 -> available=false
[Orders] Order req-abc-123 for SU-100 -> CONFIRMED
[Orders] Order req-def-456 for SU-100 -> REJECTED (no seats)
[Orders] Order req-xyz-789 for SU-200 -> REJECTED (no seats)
[System] Actor airline_service<NIL, 0> terminated (ForcefullyStopped(manual)).
[System] Actor order_service<NIL, 1> terminated (ForcefullyStopped(manual)).
```

### Session Lifecycle: Functional Behavior Style

This example models a multi-phase client session (`disconnected` -> `connecting` -> `authenticated`) using core functional `Behavior` functions (see the next example for the same workflow implemented declaratively with `FsmBehaviorLogic`):

* **Behavior-per-Phase:** Each session phase is represented by a dedicated `Behavior` factory (`disconnectedState`, `connectingState`, `authenticatedState`) that handles only the messages valid for that phase and returns `Behavior.unhandled()` for others.
* **Ephemeral Child Workers:** During authentication, the actor spawns a short-lived `auth_worker` child actor that validates the token, replies to `ctx.self`, and stops (`Behavior.stopped()`).
* **Lifecycle Hooks (`onExit` & `onStop`):** Entering `authenticatedState` schedules a self-addressed `_InactivityTimeout` timer (`ctx.scheduleSelf`), which is automatically canceled in `onExit` whenever the behavior is replaced, while `onStop` handles final cleanup on termination.

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';

// 1. Sealed message protocol.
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

// 2. Functional states.

/// State 1: Disconnected — only accepts [Connect] or [Disconnect].
Behavior<SessionMsg> disconnectedState(ActorContext<SessionMsg> ctx) {
  return Behavior(
    (msg) {
      switch (msg) {
        case Connect(:final token):
          ctx.system.log('[Session] Connecting with token "$token"...');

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
          return connectingState(ctx);

        case Disconnect():
          return Behavior.stopped();

        default:
          return Behavior.unhandled();
      }
    },
    onStop: () => ctx.system.log('[Session] Closed from disconnected state.'),
  );
}

/// State 2: Connecting — waits for [_AuthSucceeded] or [_AuthFailed].
Behavior<SessionMsg> connectingState(ActorContext<SessionMsg> ctx) {
  return Behavior(
    (msg) {
      switch (msg) {
        case _AuthSucceeded(:final userId):
          ctx.system.log('[Session] Authenticated as $userId.');
          return authenticatedState(ctx, userId: userId, commandCount: 0);

        case _AuthFailed(:final reason):
          ctx.system.log(
              '[Session] Auth failed ($reason). Returning to disconnected.');
          return disconnectedState(ctx);

        case Disconnect():
          return Behavior.stopped();

        default:
          return Behavior.unhandled();
      }
    },
    onStop: () => ctx.system.log('[Session] Socket closed during connection.'),
  );
}

/// State 3: Authenticated — handles commands and manages an inactivity timer.
Behavior<SessionMsg> authenticatedState(
  ActorContext<SessionMsg> ctx, {
  required String userId,
  required int commandCount,
}) {
  final idleTimer = ctx.scheduleSelf(
    _InactivityTimeout(),
    const Duration(milliseconds: 120),
  );

  return Behavior(
    (msg) {
      switch (msg) {
        case SendCommand(:final payload, :final replyTo):
          final nextCount = commandCount + 1;
          ctx.send(replyTo, 'ACK[$userId #$nextCount]: $payload');
          return authenticatedState(
            ctx,
            userId: userId,
            commandCount: nextCount,
          );

        case _InactivityTimeout():
          ctx.system.log('[Session] Idle timeout for $userId. Disconnecting.');
          return disconnectedState(ctx);

        case Disconnect():
          return Behavior.stopped();

        default:
          return Behavior.unhandled();
      }
    },
    onExit: () {
      idleTimer.cancel();
      ctx.system.log('[Session] Cancelled idle timer for $userId.');
    },
    onStop: () => ctx.system.log('[Session] Socket closed for $userId.'),
  );
}

/// Demonstrates a multi-phase functional actor using state functions, child
/// workers, lifecycle hooks (`onExit`, `onStop`), and self-scheduled timers.
Future<void> main() async {
  final system = ActorSystem(onLog: print);

  final session = system.spawn<SessionMsg>(
    'session',
    disconnectedState,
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

  system.terminateAll();
}
```

Output:

```txt
[Unhandled] SendCommand was not handled by session<NIL, 0> in its current state.
[Session] Connecting with token "wrong_token"...
[System] Actor auth_worker<evt#2, 0> terminated (StoppedGracefully).
[Session] Auth failed (invalid token). Returning to disconnected.
[Session] Connecting with token "secret_token"...
[System] Actor auth_worker<evt#5, 0> terminated (StoppedGracefully).
[Session] Authenticated as user_42.
[Session] Cancelled idle timer for user_42.
[Session] Cancelled idle timer for user_42.
Client received -> ACK[user_42 #1]: fetch_profile
Client received -> ACK[user_42 #2]: update_status
[Session] Idle timeout for user_42. Disconnecting.
[Session] Cancelled idle timer for user_42.
[System] Actor session<NIL, 0> terminated (ForcefullyStopped(manual)).
[Session] Closed from disconnected state.
[System] Actor client<NIL, 1> terminated (ForcefullyStopped(manual)).
```

### Session Lifecycle: Declarative FSM (`FsmBehaviorLogic`)

This example implements the exact same session workflow using `FsmBehaviorLogic` (materialized into a standard `Behavior` via `.toBehavior()`), replacing manual behavior swapping and timer tracking with structured state machine primitives:

* **Explicit State Enum & Pattern Matching:** States are modeled via `SessionState` and handled cleanly with Dart record pattern matching (`switch ((message, state.value))`), including global transitions like `(_, Disconnect())`.
* **Declarative Transitions (`switchState`):** State changes trigger scoped `entry`, `action`, and `exit` hooks automatically without duplicating cleanup logic across message branches.
* **State-Scoped Async Tasks (`invoke` & `AbortSignal`):** Both the authentication check and the inactivity watchdog run inside `invoke((signal) async { ... })`—meaning any pending async work or timer is automatically aborted and cleaned up the moment the actor leaves that state or stops.

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/src/fsm/fsm.dart';
import 'package:actor_runtime/src/fsm/fsm_behavior_logic.dart';

/// Demonstrates authoring an actor with [FsmBehaviorLogic] materialized via
/// [FsmBehaviorLogic.toBehavior] for state-scoped lifecycle hooks and `invoke`.
Future<void> main() async {
  final system = ActorSystem(onLog: print);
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
        break;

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
        break;

      default:
        break;
    }
  });

  // Start outside the listener while the machine is idle in `disconnected`
  _connectionTime = const Duration(milliseconds: 100);
  fsm.send(SignIn('user_41', '123'));
  fsm.send(SignIn('user_41', '123')); // Ignored (Behavior.unhandled)

  await finished.future;
  system.terminateAll();
}

Duration _connectionTime = Duration(milliseconds: 500);

Future<String> _fetch(String url, AbortSignal signal, String data) {
  final c = Completer<String>();
  final t = Timer(_connectionTime, () {
    if (!c.isCompleted) {
      c.complete(data);
    }
  });

  signal.listen((e) {
    t.cancel();
    if (!c.isCompleted) {
      c.completeError(e);
    }
  });

  return c.future;
}

final class Cancel extends SessionMsg {}

final class Disconnect extends SessionMsg {}

class SessionData {
  String? _error;
  String? _userId;

  String? get error => _error;
  String? get userId => _userId;
}

sealed class SessionMsg {}

enum SessionState { connected, disconnected, signingIn, signingUp }

final class SessionStateMachine
    extends FsmBehaviorLogic<SessionMsg, SessionData, SessionState> {
  final SessionData _data = SessionData();

  SessionStateMachine(ActorContext<SessionMsg> ctx)
      : super(context: ctx, initialState: SessionState.disconnected);

  @override
  SessionData get data => _data;

  String get _currentOperation =>
      state.value == SessionState.signingIn ? 'signing in' : 'signing up';

  bool get _isAuthenticating =>
      state.value == SessionState.signingIn ||
      state.value == SessionState.signingUp;

  @override
  void onStop() {
    context.system.log('[SessionFSM] FSM stopped.');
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
        break;

      case SignUp():
        if (state.value != SessionState.disconnected) {
          return Behavior.unhandled();
        }
        _startAuth(
          targetState: SessionState.signingUp,
          endpoint: 'sign-up',
          userName: message.name,
        );
        break;

      case Cancel():
        if (!_isAuthenticating) {
          return Behavior.unhandled();
        }
        _data._error = 'Canceled while $_currentOperation.';
        switchState(SessionState.disconnected);
        break;

      case Disconnect():
        if (state.value != SessionState.connected) {
          return Behavior.unhandled();
        }
        _data._userId = null;
        _data._error = null;
        switchState(SessionState.disconnected);
        break;

      case _AuthSucceeded():
        if (!_isAuthenticating) {
          return Behavior.unhandled();
        }
        _data._userId = message.userId;
        _data._error = null; // Очищаем старую ошибку при успешном входе!
        switchState(SessionState.connected);
        break;

      case _AuthFailed():
        if (!_isAuthenticating) {
          return Behavior.unhandled();
        }
        _data._error = 'Error while $_currentOperation: ${message.reason}';
        switchState(SessionState.disconnected);
        break;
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
```

Output:

```txt
[Client] State: SessionState.signingIn | userId: null | error: null
[Unhandled] SignIn was not handled by session_sm<NIL, 0> in its current state.
[Client] State: SessionState.connected | userId: user_41 | error: null
[Client] State: SessionState.disconnected | userId: null | error: null
[Client] State: SessionState.signingUp | userId: null | error: null
[Client] State: SessionState.disconnected | userId: null | error: Error while signing up: Request timed out
[System] Actor session_sm<NIL, 0> terminated (ForcefullyStopped(manual)).
[SessionFSM] FSM stopped.
```

### Reactive State Machine Facade (`Fsm` + `Observable`)

Going one step further, the `Fsm` facade turns an actor into a standalone, reactive state machine (`Fsm.spawn`) ideal for UI layers and application controllers—no `replyTo` boilerplate or intermediate client actors required:

* **High-Level `Fsm` Facade:** Instead of dealing with raw `ActorRef` addresses, callers interact with a dedicated `Fsm` handle exposing `fsm.send(...)`, `fsm.stop()`, and direct synchronous access to `fsm.state` and `fsm.data`.
* **Reactive `Observable` Model:** Both the machine's current state (`fsm.state`) and fine-grained fields inside `SessionData` (`userId`, `commandCount`, `lastError`) are `Observable` values that notify UI listeners synchronously upon transitions.
* **State-Bound Async Tasks (`invoke`):** Executes async work inside a state and maps its result (`onDone`) or failure (`onError`) to self-sent messages; if the state changes or the machine stops, `signal` is triggered and neither `onDone` nor `onError` will execute.

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/src/fsm/fsm.dart';
import 'package:actor_runtime/src/fsm/fsm_behavior_logic.dart';

/// Demonstrates authoring an actor with [FsmBehaviorLogic] for state-scoped
/// lifecycle hooks, `invoke`, cancellation, and timeouts.
Future<void> main() async {
  final system = ActorSystem(onLog: print);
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
        break;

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
        break;

      default:
        break;
    }
  });

  // Start outside the listener while the machine is idle in `disconnected`
  _connectionTime = const Duration(milliseconds: 100);
  fsm.send(SignIn('user_41', '123'));
  fsm.send(SignIn('user_41', '123')); // Ignored (Behavior.unhandled)

  await finished.future;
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
    context.system.log('[SessionFSM] FSM stopped.');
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

        break;

      case SignUp():
        if (state.value != SessionState.disconnected) {
          return Behavior.unhandled();
        }

        _startAuth(
          targetState: SessionState.signingUp,
          endpoint: 'sign-up',
          userName: message.name,
        );

        break;

      case Cancel():
        if (!_isAuthenticating) {
          return Behavior.unhandled();
        }

        _data._error = 'Canceled while $_currentOperation.';
        switchState(SessionState.disconnected);
        break;

      case Disconnect():
        if (state.value != SessionState.connected) {
          return Behavior.unhandled();
        }

        _data._userId = null;
        _data._error = null;
        switchState(SessionState.disconnected);
        break;

      case _AuthSucceeded():
        if (!_isAuthenticating) {
          return Behavior.unhandled();
        }

        _data._userId = message.userId;
        _data._error = null;
        switchState(SessionState.connected);
        break;

      case _AuthFailed():
        if (!_isAuthenticating) {
          return Behavior.unhandled();
        }

        _data._error = 'Error while $_currentOperation: ${message.reason}';
        switchState(SessionState.disconnected);
        break;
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
[Unhandled] SignIn was not handled by session_sm<NIL, 0> in its current state.
[Client] State: SessionState.connected | userId: user_41 | error: null
[Client] State: SessionState.disconnected | userId: null | error: null
[Client] State: SessionState.signingUp | userId: null | error: null
[Client] State: SessionState.disconnected | userId: null | error: Error while signing up: Request timed out
[System] Actor session_sm<NIL, 0> terminated (ForcefullyStopped(manual)).
[SessionFSM] FSM stopped.
```

### Offloading CPU-Bound Work to Isolates (`spawnInIsolate` vs `IsolateWorker`)

This example executes the same CPU-intensive prime-counting computation (`countPrimes`) inside a dedicated `Isolate` while keeping the main isolate's event loop responsive (`Heartbeat` ticks smoothly), contrasting the two isolation levels:

* **Full Actor Bridge (`spawnInIsolate` + `request`):** Spawns a full `Behavior` inside the isolate. Because an actor inside the isolate cannot route messages directly to arbitrary `ActorRef` addresses belonging to the host `ActorSystem`, `extractReplyTo` and `replaceReplyTo` bind a per-request `ReceivePort` on the host to a local `bridgeRef` inside the isolate.
* **Event-Driven Worker Facade (`spawnIsolateWorker` + `execute`):** Built directly on top of `spawnInIsolate`, this facade hides `ActorRef`, message envelopes, and `replyTo` wiring behind a reusable worker handle that delivers results or errors via `onDone` and `onError` callbacks.
* **Immediate Handle & Startup Buffering:** `spawnInIsolate` immediately returns an `ActorRef` and `spawnIsolateWorker` immediately returns an `IsolateWorker` (no `await` required) while the backing `Isolate` boots in the background; any messages sent in the meantime are buffered and flushed once the isolate signals readiness.

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor.dart';
import 'package:actor_runtime/extensions/isolate_worker.dart';

Future<void> main() async {
  final system = ActorSystem(onLog: (log) => print('  $log'));

  await _runActorIsolateExample(system);
  await _runWorkerFacadeExample(system);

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
    switch (msg) {
      case ComputePrimeCount(:final maxNumber, :final replyTo):
        final count = countPrimes(maxNumber);
        ctx.send(replyTo, count);
    }
    return Behavior.same();
  });
}

Future<void> _runActorIsolateExample(ActorSystem system) async {
  print('--- Full Actor Bridge (spawnInIsolate + request) ---');

  final mathActor = system.spawnInIsolate<HeavyMathMsg>(
    'MathIsolateActor',
    createHeavyMathActor,
  );

  final heartbeat = Timer.periodic(const Duration(milliseconds: 75), (t) {
    print('[Main Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  final done = Completer<void>();
  system.request<HeavyMathMsg, int>(
    mathActor,
    (replyTo) => ComputePrimeCount(3000000, replyTo),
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

  final worker = system.spawnIsolateWorker<int, int>(
    'MathIsolateWorker',
    countPrimes,
  );

  final heartbeat = Timer.periodic(const Duration(milliseconds: 75), (t) {
    print('[Main Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  final done = Completer<void>();
  worker.execute(
    3000000,
    timeout: const Duration(seconds: 5),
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

final class ComputePrimeCount extends HeavyMathMsg {
  final int maxNumber;

  @override
  final ActorRef<int> replyTo;

  ComputePrimeCount(this.maxNumber, this.replyTo);

  @override
  ComputePrimeCount withReplyTo(ActorRef<Object?> replyTo) =>
      ComputePrimeCount(maxNumber, replyTo.castTo());
}

sealed class HeavyMathMsg implements RequestMessage<HeavyMathMsg> {}
```

Output:

```txt
--- Full Actor Bridge (spawnInIsolate + request) ---
[Main Thread] Heartbeat #1 (UI responsive)
[Main Thread] Heartbeat #2 (UI responsive)
[Main Thread] Heartbeat #3 (UI responsive)
[Main Thread] Heartbeat #4 (UI responsive)
[Main Thread] Heartbeat #5 (UI responsive)
[Main Thread] Heartbeat #6 (UI responsive)
[Main Thread] Heartbeat #7 (UI responsive)
[Main Thread] Heartbeat #8 (UI responsive)
[Main Thread] Heartbeat #9 (UI responsive)
[Main Thread] Heartbeat #10 (UI responsive)
[Main Thread] Heartbeat #11 (UI responsive)
[Main Thread] Heartbeat #12 (UI responsive)
[Main Thread] Heartbeat #13 (UI responsive)
[Main Thread] Heartbeat #14 (UI responsive)
[Main Thread] Heartbeat #15 (UI responsive)
[Main Thread] Heartbeat #16 (UI responsive)
[Main Thread] Heartbeat #17 (UI responsive)
[Main Thread] Heartbeat #18 (UI responsive)
[Main Thread] Heartbeat #19 (UI responsive)
[Main Thread] Heartbeat #20 (UI responsive)
[Main Thread] Heartbeat #21 (UI responsive)
[Main Thread] Heartbeat #22 (UI responsive)
[Main Thread] Heartbeat #23 (UI responsive)
[Main Thread] Heartbeat #24 (UI responsive)
[Main Thread] Heartbeat #25 (UI responsive)
[Main Thread] Heartbeat #26 (UI responsive)
[Main Thread] Heartbeat #27 (UI responsive)
[Main Thread] Heartbeat #28 (UI responsive)
[Main Thread] Heartbeat #29 (UI responsive)
[Main Thread] Heartbeat #30 (UI responsive)
[Main Thread] Heartbeat #31 (UI responsive)
[Main Thread] Actor result: 216816 primes found.
  [System] Actor AskTemp_MathIsolateActor<NIL, 1> terminated (StoppedGracefully).
  [System] Actor MathIsolateActor<NIL, 0> terminated (ForcefullyStopped(manual)).

--- IsolateWorker Facade (spawnIsolateWorker + execute) ---
[Main Thread] Heartbeat #1 (UI responsive)
[Main Thread] Heartbeat #2 (UI responsive)
[Main Thread] Heartbeat #3 (UI responsive)
[Main Thread] Heartbeat #4 (UI responsive)
[Main Thread] Heartbeat #5 (UI responsive)
[Main Thread] Heartbeat #6 (UI responsive)
[Main Thread] Heartbeat #7 (UI responsive)
[Main Thread] Heartbeat #8 (UI responsive)
[Main Thread] Heartbeat #9 (UI responsive)
[Main Thread] Heartbeat #10 (UI responsive)
[Main Thread] Heartbeat #11 (UI responsive)
[Main Thread] Heartbeat #12 (UI responsive)
[Main Thread] Heartbeat #13 (UI responsive)
[Main Thread] Heartbeat #14 (UI responsive)
[Main Thread] Heartbeat #15 (UI responsive)
[Main Thread] Heartbeat #16 (UI responsive)
[Main Thread] Heartbeat #17 (UI responsive)
[Main Thread] Heartbeat #18 (UI responsive)
[Main Thread] Heartbeat #19 (UI responsive)
[Main Thread] Heartbeat #20 (UI responsive)
[Main Thread] Heartbeat #21 (UI responsive)
[Main Thread] Heartbeat #22 (UI responsive)
[Main Thread] Heartbeat #23 (UI responsive)
[Main Thread] Heartbeat #24 (UI responsive)
[Main Thread] Heartbeat #25 (UI responsive)
[Main Thread] Heartbeat #26 (UI responsive)
[Main Thread] Heartbeat #27 (UI responsive)
[Main Thread] Worker result: 216816 primes found.
  [System] Actor AskTemp_MathIsolateWorker<NIL, 3> terminated (StoppedGracefully).
  [System] Actor MathIsolateWorker<NIL, 2> terminated (ForcefullyStopped(manual)).
```

### Polymorphic Stateful Isolate Actors (`IsolateMessage<Msg>` + `askAsync` / `request`)

This example demonstrates a stateful isolate actor (`createHeavyMathActor`) that maintains internal state across messages (a computation cache and request counter) and handles a polymorphic `sealed class` protocol with different response types (`int`, `String`) as well as fire-and-forget commands (`ClearCache`):

* **Typed Isolate Protocol (`IsolateMessage<Msg>` + `castTo()`):** Implementing `IsolateMessage<Msg>` on the protocol lets `spawnInIsolate` automatically extract `replyTo` targets and rebind isolate bridge references via `copyWith(replyTo)` using `replyTo.castTo()`, keeping each request's `replyTo` strictly typed (`ActorRef<int>`, `ActorRef<String>`) with zero manual routing closures.
* **Compile-Time Exhaustiveness:** Using a `sealed class` protocol ensures the Dart compiler verifies that every message subtype implements `IsolateMessage` and is handled inside the isolate actor's `switch` expression.
* **Multiple Interaction Styles:** Demonstrates event-driven `system.request` callbacks, `Future`-based `system.askAsync` calls (serving cached results immediately without blocking the host event loop), and fire-and-forget `system.send` commands on the same isolate actor.

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor.dart';

Future<void> main() async {
  final system = ActorSystem(onLog: (log) => print('  $log'));

  final mathActor = system.spawnInIsolate<HeavyMathMsg>(
    'MathIsolateActor',
    createHeavyMathActor,
  );

  final heartbeat = Timer.periodic(const Duration(milliseconds: 150), (t) {
    print('[Main UI Thread] Heartbeat #${t.tick} (UI responsive)');
  });

  try {
    // 1. Event-driven callback style (`system.request`) -> returns `int`
    print('[Main] 1. Sending ComputePrimeCount via system.request...');
    final firstDone = Completer<void>();
    system.request<HeavyMathMsg, int>(
      mathActor,
      (replyTo) => ComputePrimeCount(3000000, replyTo),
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
    final cachedCount = await system.askAsync<HeavyMathMsg, int>(
      mathActor,
      (replyTo) => ComputePrimeCount(3000000, replyTo),
      timeout: const Duration(seconds: 5),
    );
    print('[Main]    -> Cached primes: $cachedCount');

    // 3. Different response type (`String`) on the same isolate actor
    print('[Main] 3. Querying GetCacheSummary via system.askAsync...');
    final summary = await system.askAsync<HeavyMathMsg, String>(
      mathActor,
      GetCacheSummary.new,
      timeout: const Duration(seconds: 5),
    );
    print('[Main]    -> Actor state summary: $summary');

    // 4. Fire-and-forget (`system.send`) without replyTo
    print('[Main] 4. Sending ClearCache via system.send...');
    system.send(mathActor, ClearCache());

    final afterClear = await system.askAsync<HeavyMathMsg, String>(
      mathActor,
      GetCacheSummary.new,
      timeout: const Duration(seconds: 5),
    );
    print('[Main]    -> After reset: $afterClear');
  } finally {
    heartbeat.cancel();
    system.stop(mathActor);
    system.terminateAll();
  }
}

/// Stateful actor running on a dedicated isolate.
Behavior<HeavyMathMsg> createHeavyMathActor(
  ActorContext<HeavyMathMsg> ctx, {
  Map<int, int> cache = const <int, int>{},
  int requestCount = 0,
}) {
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
    switch (msg) {
      case ComputePrimeCount(:final maxNumber, :final replyTo):
        final nextRequests = requestCount + 1;
        final cached = cache[maxNumber];
        if (cached != null) {
          ctx.send(replyTo, cached);
          return createHeavyMathActor(
            ctx,
            cache: cache,
            requestCount: nextRequests,
          );
        }

        var count = 0;
        for (var i = 2; i <= maxNumber; i++) {
          if (isPrime(i)) count++;
        }

        ctx.send(replyTo, count);
        return createHeavyMathActor(
          ctx,
          cache: <int, int>{...cache, maxNumber: count},
          requestCount: nextRequests,
        );

      case GetCacheSummary(:final replyTo):
        final summary =
            'totalRequests=$requestCount, cachedKeys=${cache.keys.toList()}';
        ctx.send(replyTo, summary);
        return Behavior.same();

      case ClearCache():
        ctx.system.log('[MathIsolateActor] Cache cleared.');
        return createHeavyMathActor(
          ctx,
          cache: const <int, int>{},
          requestCount: 0,
        );
    }
  });
}

/// Fire-and-forget command (`tell`): resets actor state without a reply.
final class ClearCache extends HeavyMathMsg with NoReplyRequest {}

/// Request returning an [int] (number of primes).
final class ComputePrimeCount extends HeavyMathMsg {
  final int maxNumber;

  @override
  final ActorRef<int> replyTo;

  ComputePrimeCount(this.maxNumber, this.replyTo);

  @override
  ComputePrimeCount withReplyTo(ActorRef<Object?> replyTo) =>
      ComputePrimeCount(maxNumber, replyTo.castTo());
}

/// Request returning a [String] (human-readable cache summary).
final class GetCacheSummary extends HeavyMathMsg {
  @override
  final ActorRef<String> replyTo;

  GetCacheSummary(this.replyTo);

  @override
  GetCacheSummary withReplyTo(ActorRef<Object?> replyTo) =>
      GetCacheSummary(replyTo.castTo());
}

sealed class HeavyMathMsg implements RequestMessage<HeavyMathMsg> {}
```

Output:

```txt
[Main] 1. Sending ComputePrimeCount via system.request...
[Main UI Thread] Heartbeat #1 (UI responsive)
[Main UI Thread] Heartbeat #2 (UI responsive)
[Main UI Thread] Heartbeat #3 (UI responsive)
[Main UI Thread] Heartbeat #4 (UI responsive)
[Main UI Thread] Heartbeat #5 (UI responsive)
[Main UI Thread] Heartbeat #6 (UI responsive)
[Main UI Thread] Heartbeat #7 (UI responsive)
[Main UI Thread] Heartbeat #8 (UI responsive)
[Main UI Thread] Heartbeat #9 (UI responsive)
[Main UI Thread] Heartbeat #10 (UI responsive)
[Main UI Thread] Heartbeat #11 (UI responsive)
[Main UI Thread] Heartbeat #14 (UI responsive)
[Main]    -> Computed primes: 216816
  [System] Actor AskTemp_MathIsolateActor<NIL, 1> terminated (StoppedGracefully).
[Main] 2. Sending same ComputePrimeCount via system.askAsync...
  [System] Actor AskTemp_MathIsolateActor<NIL, 2> terminated (StoppedGracefully).
[Main]    -> Cached primes: 216816
[Main] 3. Querying GetCacheSummary via system.askAsync...
  [System] Actor AskTemp_MathIsolateActor<NIL, 3> terminated (StoppedGracefully).
[Main]    -> Actor state summary: totalRequests=2, cachedKeys=[3000000]
[Main] 4. Sending ClearCache via system.send...
  [System] Actor AskTemp_MathIsolateActor<NIL, 4> terminated (StoppedGracefully).
[Main]    -> After reset: totalRequests=0, cachedKeys=[]
  [System] Actor MathIsolateActor<NIL, 0> terminated (ForcefullyStopped(manual)).
```

### Hard Cancellation & Managed Lifecycle (`IsolateWorker` vs `compute()`)

This example runs two sequential 5-step synchronous computations (`_steppedComputation`, 2000 ms total) and triggers an `AbortController` signal at 1000 ms, highlighting the key operational difference between one-shot isolate helpers and a managed `IsolateWorker`:

* **Unstoppable One-Shot Execution (`Isolate.run()` / `compute()`):** Once started, the caller holds only a `Future` with no handle to the underlying `Isolate`. Triggering `AbortSignal` cannot terminate the background thread—it keeps burning CPU through all 5 steps until completion.
* **Immediate Hard Termination (`IsolateWorker` + `worker.stop()`):** Because `IsolateWorker` is backed by a supervised `ActorRef` inside `ActorSystem`, wiring `signal.listen` to `worker.stop()` immediately kills the backing isolate mid-execution (stopping at step 2/5), cancels pending `execute` requests via `onError`, and cleans up temporary ask actors.

```dart
import 'dart:async';
import 'dart:isolate';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/extensions/isolate_worker.dart';

Future<void> main() async {
  final system = ActorSystem(onLog: (log) => print('  $log'));

  await _runComputeExample();
  print('\n--------------------------------------------------\n');
  await _runWorkerFacadeExample(system);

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

  final worker = system.spawnIsolateWorker<int, String>(
    'SteppedIsolateWorker',
    _steppedComputation,
  );

  final abortController = AbortController();
  final startedAt = DateTime.now();
  final done = Completer<void>();

  abortController.signal.listen((e) {
    final elapsed = DateTime.now().difference(startedAt).inMilliseconds;
    print('[Main Thread] Aborted ($e) at ${elapsed}ms -> stopping worker');
    worker.stop();
  });

  final abortTimer = Timer(const Duration(milliseconds: 1000), () {
    final elapsed = DateTime.now().difference(startedAt).inMilliseconds;
    print('[Main Thread] Triggering abort at ${elapsed}ms...');
    abortController.abort();
  });

  worker.execute(
    5,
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
[Main Thread] Aborted (AbortException) at 1009ms -> cannot stop Isolate.run()
[Isolate] step 3/5
[Isolate] step 4/5
[Isolate] step 5/5
[Isolate] Done
[Main Thread] Result: Completed 5 steps

--------------------------------------------------

--- 2. IsolateWorker (Hard Stop via AbortSignal) ---
[Isolate] step 1/5
[Isolate] step 2/5
[Main Thread] Triggering abort at 1002ms...
[Main Thread] Aborted (AbortException) at 1002ms -> stopping worker
  [System] Actor SteppedIsolateWorker<NIL, 0> terminated (ForcefullyStopped(manual)).
[Main Thread] Worker failed: Bad state: Target actor SteppedIsolateWorker<NIL, 0> terminated before replying (ForcefullyStopped(manual))
  [System] Actor AskTemp_SteppedIsolateWorker<NIL, 1> terminated (StoppedGracefully).
[Main Thread] Exit.
```

### Causal Audit & Event Diagrams (`CausalTracer` & Formatters)

Because `ActorSystem` models every message arrival as a causal `<T, M, A, P>` event (`ActorEvent`), attaching a `CausalTracer` (`onEvent: tracer.record`) captures the execution graph without changing actor logic:

* **Non-Invasive Recording & Indexing:** Stores events in an optional bounded FIFO buffer (`maxEvents`) indexed by event ID, activator ID, creation event ID, and target actor.
* **Graph Queries & Root-Cause Backtracking:** `where(...)` filters recorded events by actor, message type, or ID range, while `causalChainTo(eventId)` reconstructs the ancestor chain back to the earliest retained trigger.
* **ASCII & Mermaid Visualization (`CausalAsciiFormatter` / `CausalMermaidFormatter`):** `toAsciiTrees()` renders indented causal trees (including spawned child actors per event and `precursorId` annotations), and `toMermaidFlowchart()` exports diagrams distinguishing causal activation (`activatorId` solid links) from actor creation (`created`) and mailbox receipt order (`precursor` dotted links).

```dart
import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/causal_formatters.dart';
import 'package:actor_runtime/extensions/causal_tracer.dart';

Future<void> main() async {
  final tracer = CausalTracer(maxEvents: 100);
  final system = ActorSystem(
    onEvent: tracer.record,
    onLog: print,
  );

  final checkout = system.spawn<CheckoutMsg>(
    'checkout',
    _checkoutCoordinator,
  );

  // Trigger an external root event (activatorId == null).
  system.send(checkout, PlaceOrder('ORD-77', 150));

  await Future<void>.delayed(const Duration(milliseconds: 50));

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
          ctx.system.log('[Checkout] Order $orderId completed.');
        }
        return Behavior.same();

      case InventoryReserved(:final orderId):
        reserved = true;
        if (paid && reserved) {
          ctx.system.log('[Checkout] Order $orderId completed.');
        }
        return Behavior.same();
    }
  });
}
```

Output:

```txt
[System] Actor payment_worker<evt#1, 0> terminated (StoppedGracefully).
[System] Actor inventory_worker<evt#1, 1> terminated (StoppedGracefully).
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

[System] Actor checkout<NIL, 0> terminated (ForcefullyStopped(manual)).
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
