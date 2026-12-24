import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/persistence.dart';
import 'package:actor_runtime/extensions/supervision.dart';

sealed class AccountCmd implements RequestMessage<AccountCmd> {
  const AccountCmd();
}

final class Deposit extends AccountCmd with NoReplyRequest {
  final int amount;
  const Deposit(this.amount);
}

final class Withdraw extends AccountCmd {
  final int amount;

  @override
  final ActorRef<String> replyTo;

  const Withdraw(this.amount, this.replyTo);

  @override
  Withdraw withReplyTo(ActorRef<Object?> replyTo) =>
      Withdraw(amount, replyTo.castTo());
}

final class SimulateCrash extends AccountCmd with NoReplyRequest {
  const SimulateCrash();
}

final class GetBalance extends AccountCmd {
  @override
  final ActorRef<int> replyTo;

  const GetBalance(this.replyTo);

  @override
  GetBalance withReplyTo(ActorRef<Object?> replyTo) =>
      GetBalance(replyTo.castTo());
}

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
  const AccountState(this.balance);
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
    emptyState: const AccountState(0),
    snapshotEvery: 3,
    onRecoveryCompleted: (state) {
      print(
          '[Account:$accountId] Recovered state -> balance = ${state.balance}');
    },
    commandHandler: (ctx, state, cmd) {
      switch (cmd) {
        case Deposit(:final amount):
          return Effect.persist(Deposited(amount));

        case Withdraw(:final amount, :final replyTo):
          if (state.balance < amount) {
            return Effect.none(
              thenRun: (_) => ctx.send(replyTo, 'Rejected: insufficient funds'),
            );
          }
          return Effect.persist(
            Withdrawn(amount),
            thenRun: (newState) => ctx.send(
                replyTo, 'Approved: new balance = ${newState.balance}'),
          );

        case SimulateCrash():
          throw StateError('Hardware memory fault!');

        case GetBalance(:final replyTo):
          return Effect.none(
            thenRun: (s) => ctx.send(replyTo, s.balance),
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

  final withdrawReply = await system.askAsync<AccountCmd, String>(
    account,
    (replyTo) => Withdraw(100, replyTo),
  );
  print('[Client] $withdrawReply');

  // Crash the actor! Supervisor will respawn it and replay events from the journal.
  system.send(account, SimulateCrash());
  await Future<void>.delayed(const Duration(milliseconds: 30));

  // Verify that the recovered balance is still 650 (500 + 250 - 100)
  final balanceAfterCrash = await system.askAsync<AccountCmd, int>(
    account,
    (replyTo) {
      return GetBalance(replyTo);
    },
  );
  print('[Client] Balance after crash & recovery = $balanceAfterCrash');

  print('\n=== AUDIT LOG WITH CAUSAL EVENT IDS ===');
  for (final entry in journal.inspect<AccountEvent>('acc-42')) {
    print('  $entry');
  }

  system.terminateAll();
}
