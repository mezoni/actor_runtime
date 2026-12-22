import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/observable.dart';
import 'package:actor_runtime/src/fsm/fsm.dart';
import 'package:actor_runtime/src/fsm/fsm_behavior_logic.dart';

// 1. States, Reactive Data Model & Messages.
enum SessionState { disconnected, connecting, authenticated }

final class SessionData {
  final MutableObservable<String?> _userId = MutableObservable<String?>(null);
  final MutableObservable<int> _commandCount = MutableObservable<int>(0);
  final MutableObservable<String?> _lastError =
      MutableObservable<String?>(null);

  Observable<String?> get userId => _userId;
  Observable<int> get commandCount => _commandCount;
  Observable<String?> get lastError => _lastError;

  void _setConnecting() {
    _lastError.value = null;
  }

  void _setAuthenticated(String user) {
    _userId.value = user;
    _commandCount.value = 0;
    _lastError.value = null;
  }

  void _incrementCommands() {
    _commandCount.value = _commandCount.value + 1;
  }

  void _setDisconnected([String? error]) {
    _userId.value = null;
    _commandCount.value = 0;
    _lastError.value = error;
  }

  void _dispose() {
    _userId.dispose();
    _commandCount.dispose();
    _lastError.dispose();
  }
}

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

final class ExecuteCommand extends SessionMsg {
  final String command;
  ExecuteCommand(this.command);
}

final class _InactivityTimeout extends SessionMsg {}

final class Disconnect extends SessionMsg {}

// 2. State Machine Logic.
final class SessionStateMachine
    extends FsmBehaviorLogic<SessionMsg, SessionData, SessionState> {
  final SessionData _data = SessionData();

  SessionStateMachine(ActorContext<SessionMsg> ctx)
      : super(context: ctx, initialState: SessionState.disconnected);

  @override
  SessionData get data => _data;

  @override
  void onStop() {
    _data._dispose();
  }

  @override
  Behavior<SessionMsg> process(SessionMsg message) {
    switch ((message, state.value)) {
      case (Disconnect(), _):
        return Behavior.stopped();

      case (Connect(:final token), SessionState.disconnected):
        _connect(token);
        return Behavior.same();

      case (_AuthSucceeded(:final userId), SessionState.connecting):
        _authenticate(userId);
        return Behavior.same();

      case (_AuthFailed(:final reason), SessionState.connecting):
        switchState(
          SessionState.disconnected,
          entry: () => _data._setDisconnected(reason),
        );
        return Behavior.same();

      case (ExecuteCommand(:final command), SessionState.authenticated):
        context.system.log(
          '[SessionSM] Executing "$command" for ${_data.userId.value}',
        );
        _data._incrementCommands();
        _authenticate(_data.userId.value!);
        return Behavior.same();

      case (_InactivityTimeout(), SessionState.authenticated):
        switchState(
          SessionState.disconnected,
          entry: () =>
              _data._setDisconnected('Session expired due to inactivity'),
        );
        return Behavior.same();

      default:
        return Behavior.unhandled();
    }
  }

  void _connect(String token) {
    switchState(
      SessionState.connecting,
      entry: _data._setConnecting,
      action: () {
        invoke<String>(
          (signal) async {
            await Future<void>.delayed(const Duration(milliseconds: 20));
            signal.throwIfAborted();
            if (token != 'secret_token') {
              throw const FormatException('Invalid credentials');
            }

            return 'user_42';
          },
          onDone: (userId) => sendToSelf(_AuthSucceeded(userId)),
          onError: (error, _) => sendToSelf(_AuthFailed(error.toString())),
        );
      },
    );
  }

  void _authenticate(String userId) {
    switchState(
      SessionState.authenticated,
      entry: () {
        if (_data.userId.value != userId) {
          _data._setAuthenticated(userId);
        }
      },
      action: () {
        invoke((signal) async {
          final timer = Timer(const Duration(milliseconds: 120), () {
            if (!signal.isAborted) {
              sendToSelf(_InactivityTimeout());
            }
          });
          signal.listen(timer.cancel);
        });
      },
    );
  }
}

/// Demonstrates using the [Fsm] public facade as a reactive state machine with
/// synchronous state inspection, state listeners, and nested [Observable] data.
Future<void> main() async {
  final system = ActorSystem(onLog: print);

  // Spawn via Fsm facade instead of raw ActorSystem.spawn.
  final fsm = Fsm.spawn<SessionMsg, SessionData, SessionState>(
    system,
    'session_sm',
    SessionStateMachine.new,
  );

  // External UI / controller subscribes synchronously to state & data observables.
  final unsubState = fsm.state.listen(
    (s) => print('[UI] State changed -> $s (user=${fsm.data.userId.value})'),
    fireImmediately: true,
  );
  final unsubCount = fsm.data.commandCount.listen(
    (count) => print('[UI] Commands executed: $count'),
  );
  final unsubError = fsm.data.lastError.listen(
    (err) {
      if (err != null) print('[UI] Error banner: $err');
    },
  );

  // 1. Failed login -> UI receives error banner & returns to disconnected.
  fsm.send(Connect('wrong_token'));
  await Future<void>.delayed(const Duration(milliseconds: 50));

  // 2. Valid login -> UI transitions to authenticated.
  fsm.send(Connect('secret_token'));
  await Future<void>.delayed(const Duration(milliseconds: 50));

  // 3. Execute commands -> reactive commandCount updates synchronously.
  fsm.send(ExecuteCommand('load_dashboard'));
  await Future<void>.delayed(const Duration(milliseconds: 40));
  fsm.send(ExecuteCommand('save_settings'));

  // 4. Wait for inactivity timeout -> UI transitions back to disconnected.
  await Future<void>.delayed(const Duration(milliseconds: 150));

  // Clean up UI subscriptions and stop the machine.
  unsubState();
  unsubCount();
  unsubError();
  fsm.stop();
  await Future<void>.delayed(const Duration(milliseconds: 20));
  system.terminateAll();
}
