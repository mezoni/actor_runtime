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
