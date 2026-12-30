import 'persistence.dart';

/// Strategy contract for migrating outdated persisted event envelopes into
/// newer schema representations during journal replay without mutating
/// historical storage.
///
/// For strongly-typed single-step migrations (`From -> To`), see
/// [TypedEventUpcaster].
abstract interface class EventUpcaster {
  /// Returns `true` if this upcaster recognizes and can transform [envelope].
  bool canUpcast(PersistedEnvelope<Object?> envelope);

  /// Transforms [envelope] into zero, one, or multiple upgraded
  /// [PersistedEnvelope] envelopes.
  List<PersistedEnvelope<Object?>> upcast(PersistedEnvelope<Object?> envelope);
}

/// Ordered migration pipeline of [EventUpcaster] stages applied sequentially
/// (`V1 -> V2 -> V3`) during event journal replay.
///
/// Each stage transforms the list of [PersistedEnvelope] instances produced by
/// the preceding stage, supporting multi-hop schema evolution (for example,
/// migrating `OrderPlacedV1` to `OrderPlacedV2` and then splitting it into
/// `OrderCreatedV3` + `OrderItemAddedV3`) without mutating historical journal
/// files.
final class EventUpcasterChain {
  final List<EventUpcaster> _upcasters;

  /// Creates an immutable [EventUpcasterChain] executing [upcasters] in order.
  EventUpcasterChain(List<EventUpcaster> upcasters)
      : _upcasters = List.unmodifiable(upcasters);

  /// Runs a single [envelope] sequentially through every matching
  /// [EventUpcaster] stage in this chain.
  ///
  /// Each stage inspects all envelopes produced by the preceding stage via
  /// `EventUpcaster.canUpcast`, transforming matching envelopes with
  /// `EventUpcaster.upcast` while passing non-matching envelopes through
  /// unchanged. Returns the final list of upgraded envelopes (which may be
  /// empty if a stage filtered the event out, or contain multiple envelopes if
  /// a stage split the event).
  List<PersistedEnvelope<Object?>> apply(PersistedEnvelope<Object?> envelope) {
    var currentBatch = <PersistedEnvelope<Object?>>[envelope];
    final upcasters = _upcasters;
    for (var i = 0; i < upcasters.length; i++) {
      final upcaster = upcasters[i];
      if (currentBatch.isEmpty) {
        break;
      }

      final nextBatch = <PersistedEnvelope<Object?>>[];
      for (var j = 0; j < currentBatch.length; j++) {
        final item = currentBatch[j];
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

/// Strongly-typed helper implementing [EventUpcaster] for single-step domain
/// event schema migrations (`From -> To`).
///
/// Automatically filters incoming [PersistedEnvelope] envelopes whose payload
/// is an instance of [From] (optionally refined by [predicate]), transforms the
/// payload via [transform], and wraps each resulting [To] event in a new
/// [PersistedEnvelope] that preserves the original `persistenceId`,
/// `sequenceNr`, `timestamp`, and `causalEvent`.
final class TypedEventUpcaster<From, To> implements EventUpcaster {
  /// Optional guard predicate evaluated against matched [From] payloads.
  ///
  /// When provided, [canUpcast] returns `true` only if the event is an
  /// instance of [From] **and** `predicate(event)` returns `true`.
  final bool Function(From event)? predicate;

  /// Pure migration callback converting a legacy [From] event into zero, one,
  /// or multiple upgraded [To] events.
  final List<To> Function(From event) transform;

  /// Creates a [TypedEventUpcaster] migrating events of type [From] via
  /// [transform], optionally restricted by [predicate].
  TypedEventUpcaster({
    this.predicate,
    required this.transform,
  });

  /// Convenience factory creating an upcaster (typically typed as
  /// `TypedEventUpcaster<LegacyEvent, Never>.drop()`) that discards obsolete or
  /// deprecated events of type [From] during journal replay by returning an
  /// empty list.
  ///
  /// When [predicate] is provided, only events of type [From] satisfying
  /// `predicate(event)` are dropped while all other events pass through
  /// unchanged.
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

  /// Convenience factory creating an upcaster for standard 1-to-1 event
  /// schema migrations (`From -> To`).
  ///
  /// Converts each matched event of type [From] into a single upgraded [To]
  /// event using [mapper] while preserving the original envelope's
  /// `persistenceId`, `sequenceNr`, `timestamp`, and `causalEvent`. When
  /// [predicate] is provided, only events satisfying `predicate(event)` are
  /// migrated.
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

  @override
  bool canUpcast(PersistedEnvelope<Object?> envelope) {
    final payload = envelope.event;
    if (payload is! From) {
      return false;
    }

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

/// Decorator wrapping any [EventJournal] to transparently migrate legacy event
/// schemas on read (`readEvents`) via [chain] without mutating historical
/// records in [inner].
///
/// Write operations (`appendAll`, `saveSnapshot`) and snapshot reads
/// (`loadLatestSnapshot`) are delegated directly to [inner], while historical
/// events loaded during actor recovery are piped sequentially through every
/// matching [EventUpcaster] stage in [chain] before reaching the actor's
/// `eventHandler`.
class UpcastingEventJournal implements EventJournal {
  /// Underlying persistent [EventJournal] storing raw historical envelopes
  /// and snapshots.
  final EventJournal inner;

  /// Ordered migration pipeline applied to every [PersistedEnvelope] loaded
  /// during `readEvents`.
  final EventUpcasterChain chain;

  /// Creates an [UpcastingEventJournal] delegating storage to [inner] and
  /// transforming replayed envelopes sequentially through [upcasters].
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
  StateSnapshot<S>? loadLatestSnapshot<S>(String persistenceId) {
    return inner.loadLatestSnapshot<S>(persistenceId);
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
    for (var i = 0; i < rawEnvelopes.length; i++) {
      final raw = rawEnvelopes[i];
      final upgradedList = chain.apply(raw);
      for (var j = 0; j < upgradedList.length; j++) {
        final upgraded = upgradedList[j];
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
}
