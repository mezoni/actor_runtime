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
