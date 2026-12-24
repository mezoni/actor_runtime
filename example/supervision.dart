import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/supervision.dart';

sealed class DbMsg implements RequestMessage<DbMsg> {
  const DbMsg();
}

final class QueryUser extends DbMsg {
  final String userId;

  @override
  final ActorRef<String> replyTo;

  const QueryUser(this.userId, this.replyTo);

  @override
  QueryUser withReplyTo(ActorRef<Object?> replyTo) =>
      QueryUser(userId, replyTo.castTo());
}

Future<void> main() async {
  final system = ActorSystem(onLog: (log) => print('  $log'));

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
        switch (msg) {
          case QueryUser(:final userId, :final replyTo):
            if (!dbConnectionHealthy) {
              throw StateError('DB socket refused on attempt #$instanceId');
            }
            ctx.send(replyTo, 'Profile($userId) from worker #$instanceId');
            return Behavior.same();
        }
      });
    },
  );

  // 1. First query crashes worker #1 -> ask times out, supervisor enters 50ms backoff
  try {
    await system.askAsync<DbMsg, String>(
      dbWorker,
      (replyTo) => QueryUser('user_1', replyTo),
      timeout: const Duration(milliseconds: 30),
    );
  } on TimeoutException {
    print('[Client] Query user_1 timed out while DB crashed');
  }

  // 2. Second query arrives DURING backoff -> stashed along with its replyTo!
  final user2Future = system.askAsync<DbMsg, String>(
    dbWorker,
    (replyTo) => QueryUser('user_2', replyTo),
    timeout: const Duration(milliseconds: 200),
  );

  // 3. Simulate DB coming back online before backoff timer fires
  dbConnectionHealthy = true;

  // 4. Worker #2 boots after 50ms, processes stashed query, and replies to client!
  final profile = await user2Future;
  print('[Client] Received: $profile');

  system.terminateAll();
}
