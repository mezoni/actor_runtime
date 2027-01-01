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
