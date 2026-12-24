import 'persistence.dart';

/// Transforms an outdated persisted event of type [From] into one or more
/// newer events of type [To] during journal replay.
abstract interface class EventUpcaster {
  /// Returns `true` if this upcaster handles [envelope].
  bool canUpcast(PersistedEnvelope<Object?> envelope);

  /// Converts [envelope] into zero, one, or multiple upgraded envelopes.
  List<PersistedEnvelope<Object?>> upcast(PersistedEnvelope<Object?> envelope);
}

/// Strongly-typed helper for defining single-step schema migrations (`From -> To`).
final class TypedEventUpcaster<From, To> implements EventUpcaster {
  final bool Function(From event)? predicate;
  final List<To> Function(From event) transform;

  const TypedEventUpcaster({
    this.predicate,
    required this.transform,
  });

  /// Convenience factory for standard 1-to-1 event migrations.
  factory TypedEventUpcaster.single(
    To Function(From event) mapper, {
    bool Function(From event)? predicate,
  }) {
    return TypedEventUpcaster<From, To>(
      predicate: predicate,
      transform: (event) {
        return [mapper(event)];
      },
    );
  }

  /// Convenience factory for dropping obsolete events during replay.
  factory TypedEventUpcaster.drop({
    bool Function(From event)? predicate,
  }) {
    return TypedEventUpcaster<From, To>(
      predicate: predicate,
      transform: (_) {
        return const [];
      },
    );
  }

  @override
  bool canUpcast(PersistedEnvelope<Object?> envelope) {
    final payload = envelope.event;
    if (payload is! From) return false;
    return predicate?.call(payload) ?? true;
  }

  @override
  List<PersistedEnvelope<Object?>> upcast(PersistedEnvelope<Object?> envelope) {
    final upgradedPayloads = transform(envelope.event as From);
    if (upgradedPayloads.isEmpty) {
      return const [];
    }

    return [
      for (final nextEvent in upgradedPayloads)
        PersistedEnvelope<To>(
          persistenceId: envelope.persistenceId,
          sequenceNr: envelope.sequenceNr,
          event: nextEvent,
          timestamp: envelope.timestamp,
          causalEvent: envelope.causalEvent,
        ),
    ];
  }
}

/// Ordered pipeline of [EventUpcaster]s applied sequentially (`V1 -> V2 -> V3`).
final class EventUpcasterChain {
  EventUpcasterChain(List<EventUpcaster> upcasters)
      : _upcasters = List.unmodifiable(upcasters);

  final List<EventUpcaster> _upcasters;

  /// Runs a single [envelope] through every matching upcaster in order.
  List<PersistedEnvelope<Object?>> apply(PersistedEnvelope<Object?> envelope) {
    var currentBatch = <PersistedEnvelope<Object?>>[envelope];

    for (final upcaster in _upcasters) {
      if (currentBatch.isEmpty) break;

      final nextBatch = <PersistedEnvelope<Object?>>[];
      for (final item in currentBatch) {
        if (upcaster.canUpcast(item)) {
          nextBatch.addAll(upcaster.upcast(item));
        } else {
          nextBatch.add(item);
        }
      }
      currentBatch = nextBatch;
    }

    return currentBatch;
  }
}

/// Decorator wrapping any [EventJournal] to transparently migrate legacy events
/// on read (`readEvents`) without mutating stored historical records.
class UpcastingEventJournal implements EventJournal {
  final EventJournal inner;
  final EventUpcasterChain chain;

  UpcastingEventJournal({
    required this.inner,
    required List<EventUpcaster> upcasters,
  }) : chain = EventUpcasterChain(upcasters);

  @override
  void appendAll<E>(
      String persistenceId, List<PersistedEnvelope<E>> envelopes) {
    inner.appendAll<E>(persistenceId, envelopes);
  }

  @override
  List<PersistedEnvelope<E>> readEvents<E>(
    String persistenceId, {
    int fromSequenceNr = 1,
  }) {
    final rawEnvelopes = inner.readEvents<Object?>(
      persistenceId,
      fromSequenceNr: fromSequenceNr,
    );

    if (rawEnvelopes.isEmpty) {
      return const [];
    }

    final result = <PersistedEnvelope<E>>[];
    for (final raw in rawEnvelopes) {
      final upgradedList = chain.apply(raw);
      for (final upgraded in upgradedList) {
        result.add(
          PersistedEnvelope<E>(
            persistenceId: upgraded.persistenceId,
            sequenceNr: upgraded.sequenceNr,
            event: upgraded.event as E,
            timestamp: upgraded.timestamp,
            causalEvent: upgraded.causalEvent,
          ),
        );
      }
    }

    return List.unmodifiable(result);
  }

  @override
  void saveSnapshot<S>(StateSnapshot<S> snapshot) {
    inner.saveSnapshot<S>(snapshot);
  }

  @override
  StateSnapshot<S>? loadLatestSnapshot<S>(String persistenceId) {
    return inner.loadLatestSnapshot<S>(persistenceId);
  }
}
