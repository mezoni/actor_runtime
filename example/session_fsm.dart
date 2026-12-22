import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/src/fsm/fsm_behavior_logic.dart';

// 1. States & Messages.
enum SessionState { disconnected, connecting, authenticated }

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

// 2. FSM Behavior Logic (used directly as an internal actor Behavior).
final class SessionFsmLogic
    extends FsmBehaviorLogic<SessionMsg, String?, SessionState> {
  String? _userId;
  int _commandCount = 0;

  SessionFsmLogic(ActorContext<SessionMsg> ctx)
      : super(context: ctx, initialState: SessionState.disconnected);

  @override
  String? get data => _userId;

  @override
  void onStop() {
    context.system.log('[SessionFSM] Socket closed (final user=$_userId).');
  }

  @override
  Behavior<SessionMsg> process(SessionMsg message) {
    switch ((message, state.value)) {
      // Global transition valid from any state.
      case (Disconnect(), _):
        return Behavior.stopped();

      // State: disconnected.
      case (Connect(:final token), SessionState.disconnected):
        _startConnecting(token);
        return Behavior.same();

      // State: connecting.
      case (_AuthSucceeded(:final userId), SessionState.connecting):
        _enterAuthenticated(userId);
        return Behavior.same();

      case (_AuthFailed(:final reason), SessionState.connecting):
        context.system.log('[SessionFSM] Auth failed ($reason).');
        switchState(SessionState.disconnected);
        return Behavior.same();

      // State: authenticated.
      case (
          SendCommand(:final payload, :final replyTo),
          SessionState.authenticated
        ):
        _commandCount++;
        context.send(replyTo, 'ACK[$_userId #$_commandCount]: $payload');
        _enterAuthenticated(_userId!);
        return Behavior.same();

      case (_InactivityTimeout(), SessionState.authenticated):
        context.system
            .log('[SessionFSM] Idle timeout for $_userId. Disconnecting.');
        _userId = null;
        _commandCount = 0;
        switchState(SessionState.disconnected);
        return Behavior.same();

      default:
        return Behavior.unhandled();
    }
  }

  void _startConnecting(String token) {
    switchState(
      SessionState.connecting,
      entry: () =>
          context.system.log('[SessionFSM] Connecting with token "$token"...'),
      action: () {
        // State-scoped async task: automatically aborted if state changes or actor stops.
        invoke((signal) async {
          await Future<void>.delayed(const Duration(milliseconds: 20));
          if (signal.isAborted) return;

          if (token == 'secret_token') {
            sendToSelf(_AuthSucceeded('user_42'));
          } else {
            sendToSelf(_AuthFailed('invalid token'));
          }
        });
      },
    );
  }

  void _enterAuthenticated(String userId) {
    switchState(
      SessionState.authenticated,
      entry: () {
        _userId = userId;
        context.system.log('[SessionFSM] Authenticated as $userId.');
      },
      action: () {
        // Inactivity watchdog bound strictly to the lifetime of this state entry.
        invoke((signal) async {
          final timer = Timer(const Duration(milliseconds: 120), () {
            if (!signal.isAborted) {
              sendToSelf(_InactivityTimeout());
            }
          });
          signal.listen(timer.cancel);
        });
      },
      exit: () =>
          context.system.log('[SessionFSM] Leaving authenticated state.'),
    );
  }
}

/// Demonstrates authoring an actor with [FsmBehaviorLogic] materialized via
/// [FsmBehaviorLogic.toBehavior] for state-scoped lifecycle hooks and [invoke].
Future<void> main() async {
  final system = ActorSystem(onLog: print);

  // Materialize FsmBehaviorLogic directly as a standard actor Behavior.
  final session = system.spawn<SessionMsg>(
    'session_fsm',
    (ctx) => SessionFsmLogic(ctx).toBehavior(),
  );

  final client = system.spawn<String>('client', (_) {
    return Behavior((reply) {
      print('Client received -> $reply');
      return Behavior.same();
    });
  });

  // 1. Command before connecting -> unhandled.
  system.send(session, SendCommand('ping', replyTo: client));
  await Future<void>.delayed(const Duration(milliseconds: 40));

  // 2. Invalid token -> returns to disconnected.
  system.send(session, Connect('wrong_token'));
  await Future<void>.delayed(const Duration(milliseconds: 60));

  // 3. Valid token -> enters authenticated.
  system.send(session, Connect('secret_token'));
  await Future<void>.delayed(const Duration(milliseconds: 60));

  // 4. Commands reset the state-scoped inactivity timer.
  system.send(session, SendCommand('fetch_profile', replyTo: client));
  await Future<void>.delayed(const Duration(milliseconds: 60));
  system.send(session, SendCommand('update_status', replyTo: client));

  // 5. Inactivity timeout fires -> transitions back to disconnected.
  await Future<void>.delayed(const Duration(milliseconds: 160));

  system.terminateAll();
}
