import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/persistence.dart';
import 'package:actor_runtime/extensions/supervision.dart';
import 'package:test/test.dart';

void main() {
  group('Event Sourcing (EventSourcedBehavior)', () {
    late ActorTestKit kit;
    late InMemoryEventJournal journal;

    setUp(() {
      kit = ActorTestKit();
      journal = InMemoryEventJournal();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    test('1. Persists events with causal ActorEvent metadata and updates state',
        () {
      final probe = kit.createProbe<int>('Client');

      final counter = kit.system.spawn<String>(
        'Counter',
        (ctx) => createEventSourcedBehavior<String, int, int>(
          ctx,
          persistenceId: 'counter-1',
          journal: journal,
          emptyState: 0,
          commandHandler: (ctx, state, cmd) {
            if (cmd == 'inc') {
              return Effect.persist(1, thenRun: (s) => ctx.send(probe.ref, s));
            }
            if (cmd == 'add_two') {
              return Effect.persistAll([1, 1],
                  thenRun: (s) => ctx.send(probe.ref, s));
            }
            return Effect.none();
          },
          eventHandler: (state, event) => state + event,
        ),
      );

      kit.system.send(counter, 'inc');
      kit.system.send(counter, 'add_two');
      kit.flush();

      expect(probe.expectMessage<int>(), 1);
      expect(probe.expectMessage<int>(), 3);

      final recorded = journal.inspect<int>('counter-1');
      expect(recorded, hasLength(3));
      expect(recorded.map((e) => e.sequenceNr), [1, 2, 3]);
      // Causal ActorEvent IDs are captured automatically
      expect(recorded[0].causalEvent?.id, 1);
      expect(recorded[1].causalEvent?.id, 2);
      expect(recorded[2].causalEvent?.id, 2);
    });

    test(
        '2. Recovers full state after crash under supervision using snapshots + replay',
        () {
      final probe = kit.createProbe<int>('Client');
      final recoveredLog = <int>[];

      final supervisedCounter = kit.system.spawnSupervised<String>(
        'SupervisedCounter',
        strategy: const RestartStrategy(),
        (ctx) => createEventSourcedBehavior<String, int, int>(
          ctx,
          persistenceId: 'counter-2',
          journal: journal,
          emptyState: 0,
          snapshotEvery: 2,
          onRecoveryCompleted: recoveredLog.add,
          commandHandler: (ctx, state, cmd) {
            if (cmd == 'inc') return Effect.persist(1);
            if (cmd == 'crash') throw StateError('Simulated crash');
            if (cmd == 'get') {
              return Effect.none(thenRun: (s) => ctx.send(probe.ref, s));
            }
            return Effect.none();
          },
          eventHandler: (state, event) => state + event,
        ),
      );

      // Persist 3 events: snapshot saved at seqNr=2, event #3 replayed on top
      kit.system.send(supervisedCounter, 'inc');
      kit.system.send(supervisedCounter, 'inc');
      kit.system.send(supervisedCounter, 'inc');
      kit.flush();

      expect(journal.loadLatestSnapshot<int>('counter-2')?.sequenceNr, 2);
      expect(journal.loadLatestSnapshot<int>('counter-2')?.state, 2);

      // Crash the actor -> flush so supervisor processes the crash and respawns child-2
      kit.system.send(supervisedCounter, 'crash');
      kit.flush();

      // Now send 'get' to the recovered child-2
      kit.system.send(supervisedCounter, 'get');
      kit.flush();

      expect(recoveredLog, [0, 3]);
      expect(probe.expectMessage<int>(), 3);
    });

    test('3. Before: validates persistenceId and snapshotEvery arguments', () {
      expect(
        () => kit.system.spawnEventSourced<String, int, int>(
          'BadId',
          persistenceId: '   ',
          journal: journal,
          emptyState: 0,
          commandHandler: (ctx, state, cmd) => Effect.none(),
          eventHandler: (state, event) => state + event,
        ),
        throwsArgumentError,
      );

      expect(
        () => kit.system.spawnEventSourced<String, int, int>(
          'BadSnapshotInterval',
          persistenceId: 'valid-id',
          journal: journal,
          emptyState: 0,
          snapshotEvery: 0,
          commandHandler: (ctx, state, cmd) => Effect.none(),
          eventHandler: (state, event) => state + event,
        ),
        throwsArgumentError,
      );
    });

    test(
        '4. During: saves snapshot when persistAll jumps across snapshotEvery boundary and records virtual timestamps',
        () {
      final counter = kit.system.spawnEventSourced<List<int>, int, int>(
        'BatchCounter',
        persistenceId: 'batch-1',
        journal: journal,
        emptyState: 0,
        snapshotEvery: 3,
        commandHandler: (ctx, state, cmd) => Effect.persistAll(cmd),
        eventHandler: (state, event) => state + event,
      );

      kit.advanceTime(const Duration(seconds: 5));
      // Jump from seqNr 0 directly to 4 (crosses snapshotEvery=3 without landing on 3)
      kit.system.send(counter, [10, 20, 30, 40]);
      kit.flush();

      final snap = journal.loadLatestSnapshot<int>('batch-1');
      expect(snap, isNotNull);
      expect(snap!.sequenceNr, 4);
      expect(snap.state, 100);
      expect(snap.timestamp, const Duration(seconds: 5));

      final envelopes = journal.inspect<int>('batch-1');
      expect(envelopes.every((e) => e.timestamp == const Duration(seconds: 5)),
          isTrue);
    });

    test(
        '5. After: Effect.stop runs thenRun, invokes onStop, and terminates actor',
        () {
      final watcher = kit.createProbe<String>('Watcher');
      final lifecycleLog = <String>[];

      final actor = kit.system.spawnEventSourced<String, int, int>(
        'StoppableES',
        persistenceId: 'stop-1',
        journal: journal,
        emptyState: 10,
        commandHandler: (ctx, state, cmd) {
          if (cmd == 'shutdown') {
            return Effect.stop(
              thenRun: (finalState) => lifecycleLog.add('thenRun:$finalState'),
            );
          }
          return Effect.none();
        },
        eventHandler: (state, event) => state + event,
        onStop: () => lifecycleLog.add('onStop'),
      );
      watcher.watch(actor);

      kit.system.send(actor, 'shutdown');
      kit.flush();

      watcher.expectTerminated(actor);
      expect(lifecycleLog, ['thenRun:10', 'onStop']);
    });

    test(
        '6. Context extension: child event-sourced actor recovers from shared journal',
        () {
      final probe = kit.createProbe<int>('Client');

      // Seed prior event into journal
      journal.appendAll<int>('child-es-1', [
        const PersistedEnvelope(
          persistenceId: 'child-es-1',
          sequenceNr: 1,
          event: 50,
          timestamp: Duration.zero,
        ),
      ]);

      final parentRef = kit.system.spawn<String>('Parent', (ctx) {
        final child = ctx.spawnEventSourced<String, int, int>(
          'ChildES',
          persistenceId: 'child-es-1',
          journal: journal,
          emptyState: 0,
          commandHandler: (cCtx, state, cmd) {
            if (cmd == 'add_5') {
              return Effect.persist(5, thenRun: (s) => cCtx.send(probe.ref, s));
            }
            return Effect.none();
          },
          eventHandler: (state, event) => state + event,
        );

        return Behavior((msg) {
          ctx.send(child, msg);
          return Behavior.same();
        });
      });

      kit.system.send(parentRef, 'add_5');
      kit.flush();

      expect(probe.expectMessage<int>(), 55);
    });
  });
}
