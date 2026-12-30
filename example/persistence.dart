import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/persistence.dart';
import 'package:actor_runtime/extensions/supervision.dart';

sealed class AccountCmd implements IMessageEnvelope {}

final class Deposit extends AccountCmd with MessageEnvelope<AccountCmd, void> {
  final int amount;

  Deposit(this.amount);
}

final class Withdraw extends AccountCmd
    with MessageEnvelope<AccountCmd, String> {
  final int amount;

  Withdraw(this.amount);
}

final class SimulateCrash extends AccountCmd
    with MessageEnvelope<AccountCmd, void> {}

final class GetBalance extends AccountCmd
    with MessageEnvelope<AccountCmd, int> {}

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
      switch (cmd) {
        case Deposit(:final amount):
          return Effect.persist(Deposited(amount));

        case Withdraw(:final amount):
          if (state.balance < amount) {
            return Effect.none(
              thenRun: (_) => cmd.reply(ctx, 'Rejected: insufficient funds'),
            );
          }
          return Effect.persist(
            Withdrawn(amount),
            thenRun: (newState) =>
                cmd.reply(ctx, 'Approved: new balance = ${newState.balance}'),
          );

        case SimulateCrash():
          throw StateError('Hardware memory fault!');

        case GetBalance():
          return Effect.none(
            thenRun: (s) => cmd.reply(ctx, s.balance),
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
  final system = ActorSystem(onLog: (log) => print('  $log'));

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
