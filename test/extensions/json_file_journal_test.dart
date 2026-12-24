import 'dart:io';

import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/event_upcasting.dart';
import 'package:actor_runtime/extensions/json_file_journal.dart';
import 'package:actor_runtime/extensions/persistence.dart';
import 'package:test/test.dart';

void main() {
  group('JsonFileEventJournal & Codec', () {
    late Directory tempDir;
    late JsonCodecRegistry registry;

    setUp(() {
      tempDir = Directory.systemTemp.createTempSync('actor_journal_test_');
      registry = JsonCodecRegistry()
        ..register<String>(
          TypeSerializer(
            typeKey: 'StringEvent',
            toJson: (v) => {'value': v},
            fromJson: (json) => json['value'] as String,
          ),
        )
        ..register<int>(
          TypeSerializer(
            typeKey: 'IntState',
            toJson: (v) => {'count': v},
            fromJson: (json) => json['count'] as int,
          ),
        );
    });

    tearDown(() {
      if (tempDir.existsSync()) {
        tempDir.deleteSync(recursive: true);
      }
    });

    test(
        '1. Persists events and snapshots to disk across separate ActorSystems',
        () {
      // System 1: persist 3 events with snapshotEvery = 2
      final kit1 = ActorTestKit();
      final journal1 = JsonFileEventJournal(
        directory: tempDir,
        registry: registry,
      );

      final actor1 = kit1.system.spawn<String>(
        'DiskCounter',
        (ctx) => createEventSourcedBehavior<String, String, int>(
          ctx,
          persistenceId: 'disk-counter',
          journal: journal1,
          emptyState: 0,
          snapshotEvery: 2,
          commandHandler: (ctx, state, cmd) => Effect.persist(cmd),
          eventHandler: (state, event) => state + 1,
        ),
      );

      kit1.system.send(actor1, 'e1');
      kit1.system.send(actor1, 'e2');
      kit1.system.send(actor1, 'e3');
      kit1.flush();
      kit1.system.terminateAll();

      // System 2: cold restart from disk with upcasting wrapper
      final kit2 = ActorTestKit();
      final journal2 = UpcastingEventJournal(
        inner: JsonFileEventJournal(directory: tempDir, registry: registry),
        upcasters: [
          TypedEventUpcaster<String, String>.single((e) => 'upcasted:$e'),
        ],
      );

      final replayedEvents = <String>[];
      final probe = kit2.createProbe<int>('Client');

      final actor2 = kit2.system.spawn<String>(
        'DiskCounter',
        (ctx) => createEventSourcedBehavior<String, String, int>(
          ctx,
          persistenceId: 'disk-counter',
          journal: journal2,
          emptyState: 0,
          commandHandler: (ctx, state, cmd) {
            if (cmd == 'get') {
              return Effect.none(thenRun: (s) => ctx.send(probe.ref, s));
            }
            return Effect.none();
          },
          eventHandler: (state, event) {
            replayedEvents.add(event);
            return state + 1;
          },
        ),
      );

      kit2.system.send(actor2, 'get');
      kit2.flush();

      // Snapshot at seqNr=2 restored state=2; only seqNr=3 ('e3') was replayed & upcasted
      expect(replayedEvents, ['upcasted:e3']);
      expect(probe.expectMessage<int>(), 3);

      // Causal metadata survived disk serialization
      final rawOnDisk = journal1.readEvents<String>('disk-counter');
      expect(rawOnDisk.first.causalEvent?.id, 1);

      kit2.system.terminateAll();
    });

    test(
        '2. Before: rejects duplicate codec registrations and unregistered payloads',
        () {
      expect(
        () => registry.register<String>(
          TypeSerializer(
            typeKey: 'OtherKey',
            toJson: (v) => {'v': v},
            fromJson: (j) => j['v'] as String,
          ),
        ),
        throwsArgumentError,
      );

      expect(
        () => registry.register<double>(
          TypeSerializer(
            typeKey: 'StringEvent',
            toJson: (v) => {'v': v},
            fromJson: (j) => j['v'] as double,
          ),
        ),
        throwsArgumentError,
      );

      expect(() => registry.encode(null), throwsStateError);
      expect(() => registry.encode(3.14), throwsStateError);
    });

    test(
        '3. During: isolates colliding persistenceIds (e.g. user/1 vs user:1) into separate files',
        () {
      final journal = JsonFileEventJournal(
        directory: tempDir,
        registry: registry,
      );

      journal.appendAll<String>('user/1', [
        const PersistedEnvelope(
          persistenceId: 'user/1',
          sequenceNr: 1,
          event: 'from-slash',
          timestamp: Duration.zero,
        ),
      ]);
      journal.appendAll<String>('user:1', [
        const PersistedEnvelope(
          persistenceId: 'user:1',
          sequenceNr: 1,
          event: 'from-colon',
          timestamp: Duration.zero,
        ),
      ]);

      expect(
        journal.readEvents<String>('user/1').map((e) => e.event),
        ['from-slash'],
      );
      expect(
        journal.readEvents<String>('user:1').map((e) => e.event),
        ['from-colon'],
      );
    });

    test('4. After: throws descriptive FormatException on truncated JSONL line',
        () {
      final journal = JsonFileEventJournal(
        directory: tempDir,
        registry: registry,
      );

      journal.appendAll<String>('corrupt-stream', [
        const PersistedEnvelope(
          persistenceId: 'corrupt-stream',
          sequenceNr: 1,
          event: 'valid-line',
          timestamp: Duration.zero,
        ),
      ]);

      final eventFile = tempDir
          .listSync()
          .whereType<File>()
          .firstWhere((f) => f.path.endsWith('.events.jsonl'));
      eventFile.writeAsStringSync('{"broken_json":\n', mode: FileMode.append);

      expect(
        () => journal.readEvents<String>('corrupt-stream'),
        throwsFormatException,
      );
    });
  });
}
