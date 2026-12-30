import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/event_upcasting.dart';
import 'package:actor_runtime/extensions/persistence.dart';
import 'package:test/test.dart';

// ---------------------------------------------------------------------------
// Test domain events (V1 -> V2 -> V3 evolution)
// ---------------------------------------------------------------------------

sealed class OrderEvent {
  const OrderEvent();
}

final class OrderPlacedV1 extends OrderEvent {
  final String orderId;
  final double amount;

  const OrderPlacedV1(this.orderId, this.amount);
}

final class OrderPlacedV2 extends OrderEvent {
  final String orderId;
  final double amount;
  final String currency;

  const OrderPlacedV2(this.orderId, this.amount, this.currency);

  @override
  bool operator ==(Object other) =>
      other is OrderPlacedV2 &&
      other.orderId == orderId &&
      other.amount == amount &&
      other.currency == currency;

  @override
  int get hashCode => Object.hash(orderId, amount, currency);
}

final class OrderCreatedV3 extends OrderEvent {
  final String orderId;
  final String currency;

  const OrderCreatedV3(this.orderId, this.currency);

  @override
  bool operator ==(Object other) =>
      other is OrderCreatedV3 &&
      other.orderId == orderId &&
      other.currency == currency;

  @override
  int get hashCode => Object.hash(orderId, currency);
}

final class OrderChargedV3 extends OrderEvent {
  final String orderId;
  final double amount;

  const OrderChargedV3(this.orderId, this.amount);

  @override
  bool operator ==(Object other) =>
      other is OrderChargedV3 &&
      other.orderId == orderId &&
      other.amount == amount;

  @override
  int get hashCode => Object.hash(orderId, amount);
}

final class LegacyAuditEvent extends OrderEvent {
  final String note;
  final bool obsolete;

  const LegacyAuditEvent(this.note, {required this.obsolete});

  @override
  bool operator ==(Object other) =>
      other is LegacyAuditEvent &&
      other.note == note &&
      other.obsolete == obsolete;

  @override
  int get hashCode => Object.hash(note, obsolete);
}

void main() {
  group('TypedEventUpcaster', () {
    test('single() migrates 1-to-1 and preserves envelope metadata', () {
      final upcaster = TypedEventUpcaster<OrderPlacedV1, OrderPlacedV2>.single(
        (v1) => OrderPlacedV2(v1.orderId, v1.amount, 'USD'),
      );

      final envelope = PersistedEnvelope<Object?>(
        persistenceId: 'order-1',
        sequenceNr: 42,
        event: const OrderPlacedV1('order-1', 99.5),
        timestamp: const Duration(seconds: 12),
      );

      expect(upcaster.canUpcast(envelope), isTrue);

      final upgraded = upcaster.upcast(envelope);
      expect(upgraded, hasLength(1));
      expect(upgraded.single.persistenceId, 'order-1');
      expect(upgraded.single.sequenceNr, 42);
      expect(upgraded.single.timestamp, const Duration(seconds: 12));
      expect(
        upgraded.single.event,
        const OrderPlacedV2('order-1', 99.5, 'USD'),
      );
    });

    test('canUpcast returns false for non-matching event types', () {
      final upcaster = TypedEventUpcaster<OrderPlacedV1, OrderPlacedV2>.single(
        (v1) => OrderPlacedV2(v1.orderId, v1.amount, 'USD'),
      );

      final unrelated = PersistedEnvelope<Object?>(
        persistenceId: 'order-1',
        sequenceNr: 1,
        event: const OrderPlacedV2('order-1', 10.0, 'EUR'),
        timestamp: Duration.zero,
      );

      expect(upcaster.canUpcast(unrelated), isFalse);
    });

    test('predicate restricts both canUpcast and migration scope', () {
      final upcaster = TypedEventUpcaster<OrderPlacedV1, OrderPlacedV2>.single(
        (v1) => OrderPlacedV2(v1.orderId, v1.amount, 'EUR'),
        predicate: (v1) => v1.amount >= 100.0,
      );

      final smallOrder = PersistedEnvelope<Object?>(
        persistenceId: 'order-1',
        sequenceNr: 1,
        event: const OrderPlacedV1('order-1', 50.0),
        timestamp: Duration.zero,
      );
      final largeOrder = PersistedEnvelope<Object?>(
        persistenceId: 'order-1',
        sequenceNr: 2,
        event: const OrderPlacedV1('order-1', 150.0),
        timestamp: Duration.zero,
      );

      expect(upcaster.canUpcast(smallOrder), isFalse);
      expect(upcaster.canUpcast(largeOrder), isTrue);
      expect(
        upcaster.upcast(largeOrder).single.event,
        const OrderPlacedV2('order-1', 150.0, 'EUR'),
      );
    });

    test('splits a single event into multiple events (1-to-N)', () {
      final splitter = TypedEventUpcaster<OrderPlacedV2, OrderEvent>(
        transform: (v2) => [
          OrderCreatedV3(v2.orderId, v2.currency),
          OrderChargedV3(v2.orderId, v2.amount),
        ],
      );

      final envelope = PersistedEnvelope<Object?>(
        persistenceId: 'order-7',
        sequenceNr: 5,
        event: const OrderPlacedV2('order-7', 250.0, 'GBP'),
        timestamp: const Duration(milliseconds: 500),
      );

      final result = splitter.upcast(envelope);
      expect(result, hasLength(2));

      expect(result[0].persistenceId, 'order-7');
      expect(result[0].sequenceNr, 5);
      expect(result[0].timestamp, const Duration(milliseconds: 500));
      expect(result[0].event, const OrderCreatedV3('order-7', 'GBP'));

      expect(result[1].persistenceId, 'order-7');
      expect(result[1].sequenceNr, 5);
      expect(result[1].timestamp, const Duration(milliseconds: 500));
      expect(result[1].event, const OrderChargedV3('order-7', 250.0));
    });

    test('drop() removes matched events and supports optional predicate', () {
      final dropObsolete = TypedEventUpcaster<LegacyAuditEvent, Never>.drop(
        predicate: (e) => e.obsolete,
      );

      final obsoleteEnv = PersistedEnvelope<Object?>(
        persistenceId: 'order-1',
        sequenceNr: 1,
        event: const LegacyAuditEvent('tmp', obsolete: true),
        timestamp: Duration.zero,
      );
      final activeEnv = PersistedEnvelope<Object?>(
        persistenceId: 'order-1',
        sequenceNr: 2,
        event: const LegacyAuditEvent('keep', obsolete: false),
        timestamp: Duration.zero,
      );

      expect(dropObsolete.canUpcast(obsoleteEnv), isTrue);
      expect(dropObsolete.upcast(obsoleteEnv), isEmpty);
      expect(dropObsolete.canUpcast(activeEnv), isFalse);
    });
  });

  group('EventUpcasterChain', () {
    test('returns original envelope unchanged when chain is empty', () {
      final chain = EventUpcasterChain(const []);
      final envelope = PersistedEnvelope<Object?>(
        persistenceId: 'order-1',
        sequenceNr: 1,
        event: const OrderPlacedV1('order-1', 10.0),
        timestamp: Duration.zero,
      );

      final result = chain.apply(envelope);
      expect(result, hasLength(1));
      expect(result.single, same(envelope));
    });

    test('applies multi-hop stages sequentially (V1 -> V2 -> V3 split)', () {
      final v1ToV2 = TypedEventUpcaster<OrderPlacedV1, OrderPlacedV2>.single(
        (v1) => OrderPlacedV2(v1.orderId, v1.amount, 'USD'),
      );
      final v2ToV3 = TypedEventUpcaster<OrderPlacedV2, OrderEvent>(
        transform: (v2) => [
          OrderCreatedV3(v2.orderId, v2.currency),
          OrderChargedV3(v2.orderId, v2.amount),
        ],
      );

      final chain = EventUpcasterChain([v1ToV2, v2ToV3]);

      final result = chain.apply(
        PersistedEnvelope<Object?>(
          persistenceId: 'order-9',
          sequenceNr: 1,
          event: const OrderPlacedV1('order-9', 75.0),
          timestamp: const Duration(seconds: 1),
        ),
      );

      expect(result.map((e) => e.event).toList(), [
        const OrderCreatedV3('order-9', 'USD'),
        const OrderChargedV3('order-9', 75.0),
      ]);
    });

    test(
        'handles intermediate drop (1 -> 0) cleanly without failing later stages',
        () {
      final dropV1 = TypedEventUpcaster<OrderPlacedV1, Never>.drop();
      final v2ToV3 = TypedEventUpcaster<OrderPlacedV2, OrderCreatedV3>.single(
        (v2) => OrderCreatedV3(v2.orderId, v2.currency),
      );

      final chain = EventUpcasterChain([dropV1, v2ToV3]);

      final result = chain.apply(
        PersistedEnvelope<Object?>(
          persistenceId: 'order-1',
          sequenceNr: 1,
          event: const OrderPlacedV1('order-1', 10.0),
          timestamp: Duration.zero,
        ),
      );

      expect(result, isEmpty);
    });

    test('defensively copies upcasters list on construction', () {
      final source = <EventUpcaster>[
        TypedEventUpcaster<OrderPlacedV1, OrderPlacedV2>.single(
          (v1) => OrderPlacedV2(v1.orderId, v1.amount, 'USD'),
        ),
      ];
      final chain = EventUpcasterChain(source);

      source.clear();

      final result = chain.apply(
        PersistedEnvelope<Object?>(
          persistenceId: 'order-1',
          sequenceNr: 1,
          event: const OrderPlacedV1('order-1', 10.0),
          timestamp: Duration.zero,
        ),
      );

      expect(result.single.event, isA<OrderPlacedV2>());
    });
  });

  group('UpcastingEventJournal', () {
    late InMemoryEventJournal rawJournal;
    late UpcastingEventJournal journal;

    setUp(() {
      rawJournal = InMemoryEventJournal();
      journal = UpcastingEventJournal(
        inner: rawJournal,
        upcasters: [
          TypedEventUpcaster<LegacyAuditEvent, Never>.drop(
            predicate: (e) => e.obsolete,
          ),
          TypedEventUpcaster<OrderPlacedV1, OrderPlacedV2>.single(
            (v1) => OrderPlacedV2(v1.orderId, v1.amount, 'USD'),
          ),
          TypedEventUpcaster<OrderPlacedV2, OrderEvent>(
            transform: (v2) => [
              OrderCreatedV3(v2.orderId, v2.currency),
              OrderChargedV3(v2.orderId, v2.amount),
            ],
          ),
        ],
      );
    });

    test('upcasts events on readEvents without mutating raw inner storage', () {
      rawJournal.appendAll('order-1', [
        PersistedEnvelope<OrderEvent>(
          persistenceId: 'order-1',
          sequenceNr: 1,
          event: const LegacyAuditEvent('debug', obsolete: true),
          timestamp: const Duration(milliseconds: 10),
        ),
        PersistedEnvelope<OrderEvent>(
          persistenceId: 'order-1',
          sequenceNr: 2,
          event: const OrderPlacedV1('order-1', 49.0),
          timestamp: const Duration(milliseconds: 20),
        ),
        PersistedEnvelope<OrderEvent>(
          persistenceId: 'order-1',
          sequenceNr: 3,
          event: const LegacyAuditEvent('important', obsolete: false),
          timestamp: const Duration(milliseconds: 30),
        ),
      ]);

      final replayed = journal.readEvents<OrderEvent>('order-1');
      expect(replayed.map((e) => e.event).toList(), [
        const OrderCreatedV3('order-1', 'USD'),
        const OrderChargedV3('order-1', 49.0),
        const LegacyAuditEvent('important', obsolete: false),
      ]);

      final rawStored = rawJournal.inspect<OrderEvent>('order-1');
      expect(rawStored, hasLength(3));
      expect(rawStored[0].event, isA<LegacyAuditEvent>());
      expect(rawStored[1].event, isA<OrderPlacedV1>());
      expect(rawStored[2].event, isA<LegacyAuditEvent>());
    });

    test('respects fromSequenceNr when reading through UpcastingEventJournal',
        () {
      rawJournal.appendAll('order-1', [
        PersistedEnvelope<OrderEvent>(
          persistenceId: 'order-1',
          sequenceNr: 1,
          event: const OrderPlacedV1('order-1', 10.0),
          timestamp: Duration.zero,
        ),
        PersistedEnvelope<OrderEvent>(
          persistenceId: 'order-1',
          sequenceNr: 2,
          event: const OrderPlacedV1('order-1', 20.0),
          timestamp: Duration.zero,
        ),
      ]);

      final partial =
          journal.readEvents<OrderEvent>('order-1', fromSequenceNr: 2);
      expect(partial.map((e) => e.event).toList(), [
        const OrderCreatedV3('order-1', 'USD'),
        const OrderChargedV3('order-1', 20.0),
      ]);
    });

    test('delegates appendAll, saveSnapshot, and loadLatestSnapshot to inner',
        () {
      journal.appendAll('order-2', [
        PersistedEnvelope<OrderEvent>(
          persistenceId: 'order-2',
          sequenceNr: 1,
          event: const OrderCreatedV3('order-2', 'EUR'),
          timestamp: Duration.zero,
        ),
      ]);

      expect(rawJournal.inspect<OrderEvent>('order-2'), hasLength(1));

      final snapshot = StateSnapshot<String>(
        persistenceId: 'order-2',
        sequenceNr: 1,
        state: 'snapshot-state',
        timestamp: const Duration(seconds: 5),
      );
      journal.saveSnapshot(snapshot);

      final loaded = journal.loadLatestSnapshot<String>('order-2');
      expect(loaded, isNotNull);
      expect(loaded!.sequenceNr, 1);
      expect(loaded.state, 'snapshot-state');
    });

    test('seamlessly recovers an event-sourced actor from legacy V1 events',
        () async {
      rawJournal.appendAll('order-100', [
        PersistedEnvelope<OrderEvent>(
          persistenceId: 'order-100',
          sequenceNr: 1,
          event: const OrderPlacedV1('order-100', 120.0),
          timestamp: Duration.zero,
        ),
      ]);

      final system = ActorSystem();
      String? recoveredSummary;

      try {
        system.spawnEventSourced<String, OrderEvent, String>(
          'order_actor',
          persistenceId: 'order-100',
          journal: journal,
          emptyState: 'empty',
          commandHandler: (ctx, state, cmd) => Effect.none(),
          eventHandler: (state, event) => switch (event) {
            OrderCreatedV3(:final orderId, :final currency) =>
              'created:$orderId($currency)',
            OrderChargedV3(:final amount) => '$state|charged:$amount',
            _ => state,
          },
          onRecoveryCompleted: (state) {
            recoveredSummary = state;
          },
        );

        await Future<void>.delayed(const Duration(milliseconds: 50));
        expect(recoveredSummary, 'created:order-100(USD)|charged:120.0');
      } finally {
        system.terminateAll();
      }
    });
  });
}
