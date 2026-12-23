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
