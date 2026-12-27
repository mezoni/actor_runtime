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

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}
