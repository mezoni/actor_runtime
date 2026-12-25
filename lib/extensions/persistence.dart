import '../actors.dart';

/// Creates an Event-Sourced [Behavior] backed by [journal].
Behavior<C> createEventSourcedBehavior<C, E, S>(
  ActorContext<C> ctx, {
  required String persistenceId,
  required EventJournal journal,
  required S emptyState,
  required CommandHandler<C, E, S> commandHandler,
  required EventHandler<S, E> eventHandler,
  int? snapshotEvery,
  void Function(S recoveredState)? onRecoveryCompleted,
  void Function()? onStop,
}) {
  if (persistenceId.trim().isEmpty) {
    throw ArgumentError.value(
      persistenceId,
      'persistenceId',
      'Must not be empty.',
    );
  }

  if (snapshotEvery != null && snapshotEvery <= 0) {
    throw ArgumentError.value(
      snapshotEvery,
      'snapshotEvery',
      'Must be greater than zero.',
    );
  }

  final machine = _EventSourcedMachine<C, E, S>(
    ctx,
    persistenceId: persistenceId,
    journal: journal,
    emptyState: emptyState,
    commandHandler: commandHandler,
    eventHandler: eventHandler,
    snapshotEvery: snapshotEvery,
  );

  machine.recover(onRecoveryCompleted);
  return Behavior<C>(
    machine.handleCommand,
    onStop: onStop,
  );
}

/// Command processor returning an [Effect] describing what events to persist.
typedef CommandHandler<C, E, S> = Effect<E, S> Function(
  ActorContext<C> ctx,
  S state,
  C command,
);

/// Pure domain reducer that folds a persisted [event] into [state].
typedef EventHandler<S, E> = S Function(S state, E event);

/// Declarative effect returned by an event-sourced [CommandHandler].
sealed class Effect<E, S> {
  const Effect();

  /// Leaves state unchanged without writing to the journal, optionally running [thenRun].
  static Effect<E, S> none<E, S>({
    void Function(S currentState)? thenRun,
  }) {
    return _NoneEffect<E, S>(thenRun: thenRun, stopAfter: false);
  }

  /// Persists a single [event], applies it to state, and optionally runs [thenRun].
  static Effect<E, S> persist<E, S>(
    E event, {
    void Function(S newState)? thenRun,
  }) {
    return _PersistEffect<E, S>([event], thenRun: thenRun, stopAfter: false);
  }

  /// Atomically persists multiple [events] in order, applies them to state,
  /// and optionally runs [thenRun].
  static Effect<E, S> persistAll<E, S>(
    List<E> events, {
    void Function(S newState)? thenRun,
  }) {
    return _PersistEffect<E, S>(events, thenRun: thenRun, stopAfter: false);
  }

  /// Stops the actor gracefully without persisting new events.
  static Effect<E, S> stop<E, S>({
    void Function(S currentState)? thenRun,
  }) {
    return _NoneEffect<E, S>(thenRun: thenRun, stopAfter: true);
  }
}

/// Synchronous storage contract for Event Sourcing journals and snapshots.
abstract interface class EventJournal {
  /// Appends [envelopes] to the journal for [persistenceId].
  void appendAll<E>(String persistenceId, List<PersistedEnvelope<E>> envelopes);

  /// Loads the most recent snapshot for [persistenceId], if any.
  StateSnapshot<S>? loadLatestSnapshot<S>(String persistenceId);

  /// Reads all persisted events for [persistenceId] starting from [fromSequenceNr] (inclusive).
  List<PersistedEnvelope<E>> readEvents<E>(
    String persistenceId, {
    int fromSequenceNr = 1,
  });

  /// Saves a state [snapshot] for [persistenceId].
  void saveSnapshot<S>(StateSnapshot<S> snapshot);
}

/// In-memory [EventJournal] implementation suitable for tests, prototyping,
/// and deterministic replay.
class InMemoryEventJournal implements EventJournal {
  final Map<String, List<PersistedEnvelope<Object?>>> _events = {};
  final Map<String, StateSnapshot<Object?>> _snapshots = {};

  @override
  void appendAll<E>(
    String persistenceId,
    List<PersistedEnvelope<E>> envelopes,
  ) {
    if (envelopes.isEmpty) {
      return;
    }

    (_events[persistenceId] ??= []).addAll(envelopes);
  }

  /// Returns all raw envelopes recorded for [persistenceId] (useful for auditing).
  List<PersistedEnvelope<E>> inspect<E>(String persistenceId) {
    final list = _events[persistenceId] ?? const [];
    return List.unmodifiable(list.cast<PersistedEnvelope<E>>());
  }

  @override
  StateSnapshot<S>? loadLatestSnapshot<S>(String persistenceId) {
    final snap = _snapshots[persistenceId];
    if (snap == null) {
      return null;
    }

    return StateSnapshot<S>(
      persistenceId: snap.persistenceId,
      sequenceNr: snap.sequenceNr,
      state: snap.state as S,
      timestamp: snap.timestamp,
    );
  }

  @override
  List<PersistedEnvelope<E>> readEvents<E>(
    String persistenceId, {
    int fromSequenceNr = 1,
  }) {
    final list = _events[persistenceId];
    if (list == null || list.isEmpty) {
      return const [];
    }

    return List.unmodifiable(
      list
          .where((e) => e.sequenceNr >= fromSequenceNr)
          .cast<PersistedEnvelope<E>>(),
    );
  }

  @override
  void saveSnapshot<S>(StateSnapshot<S> snapshot) {
    _snapshots[snapshot.persistenceId] = snapshot;
  }
}

/// Envelope wrapping a persisted domain [event] with its sequence number,
/// monotonic timestamp, and optional causal [ActorEvent] metadata (`<T, M, A, P>`).
final class PersistedEnvelope<E> {
  final String persistenceId;
  final int sequenceNr;
  final E event;
  final Duration timestamp;
  final ActorEvent? causalEvent;

  const PersistedEnvelope({
    required this.persistenceId,
    required this.sequenceNr,
    required this.event,
    required this.timestamp,
    this.causalEvent,
  });

  @override
  String toString() {
    return 'PersistedEnvelope($persistenceId#$sequenceNr: $event, causal=${causalEvent?.id ?? "NIL"})';
  }
}

/// Point-in-time snapshot of an actor's [state] at [sequenceNr].
final class StateSnapshot<S> {
  final String persistenceId;
  final int sequenceNr;
  final S state;
  final Duration timestamp;

  StateSnapshot({
    required this.persistenceId,
    required this.sequenceNr,
    required this.state,
    required this.timestamp,
  });
}

final class _EventSourcedMachine<C, E, S> {
  final ActorContext<C> ctx;
  final String persistenceId;
  final EventJournal journal;
  final CommandHandler<C, E, S> commandHandler;
  final EventHandler<S, E> eventHandler;
  final int? snapshotEvery;
  S _state;
  int _sequenceNr = 0;
  int _lastSnapshotSeqNr = 0;

  _EventSourcedMachine(
    this.ctx, {
    required this.persistenceId,
    required this.journal,
    required S emptyState,
    required this.commandHandler,
    required this.eventHandler,
    required this.snapshotEvery,
  }) : _state = emptyState;

  Behavior<C> handleCommand(C command) {
    final effect = commandHandler(ctx, _state, command);

    switch (effect) {
      case _NoneEffect(:final thenRun, :final stopAfter):
        thenRun?.call(_state);
        return stopAfter ? Behavior.stopped() : Behavior.same();

      case _PersistEffect(:final events, :final thenRun, :final stopAfter):
        if (events.isNotEmpty) {
          _persistEvents(events);
        }

        thenRun?.call(_state);
        return stopAfter ? Behavior.stopped() : Behavior.same();
    }
  }

  void recover(void Function(S recoveredState)? onRecoveryCompleted) {
    final snapshot = journal.loadLatestSnapshot<S>(persistenceId);
    if (snapshot != null) {
      _state = snapshot.state;
      _sequenceNr = snapshot.sequenceNr;
      _lastSnapshotSeqNr = snapshot.sequenceNr;
    }

    final replayed = journal.readEvents<E>(
      persistenceId,
      fromSequenceNr: _sequenceNr + 1,
    );

    for (var i = 0; i < replayed.length; i++) {
      final envelope = replayed[i];
      _state = eventHandler(_state, envelope.event);
      _sequenceNr = envelope.sequenceNr;
    }

    onRecoveryCompleted?.call(_state);
  }

  void _persistEvents(List<E> events) {
    final now = ctx.system.now;
    final causal = ctx.currentEvent;
    final envelopes = <PersistedEnvelope<E>>[];
    for (var i = 0; i < events.length; i++) {
      final event = events[i];
      _sequenceNr++;
      envelopes.add(
        PersistedEnvelope<E>(
          persistenceId: persistenceId,
          sequenceNr: _sequenceNr,
          event: event,
          timestamp: now,
          causalEvent: causal,
        ),
      );

      _state = eventHandler(_state, event);
    }

    journal.appendAll<E>(persistenceId, envelopes);
    final interval = snapshotEvery;
    if (interval != null && (_sequenceNr - _lastSnapshotSeqNr) >= interval) {
      _lastSnapshotSeqNr = _sequenceNr;
      journal.saveSnapshot(
        StateSnapshot<S>(
          persistenceId: persistenceId,
          sequenceNr: _sequenceNr,
          state: _state,
          timestamp: now,
        ),
      );
    }
  }
}

final class _NoneEffect<E, S> extends Effect<E, S> {
  final void Function(S currentState)? thenRun;
  final bool stopAfter;

  _NoneEffect({
    this.thenRun,
    required this.stopAfter,
  });
}

final class _PersistEffect<E, S> extends Effect<E, S> {
  final List<E> events;
  final void Function(S newState)? thenRun;
  final bool stopAfter;

  _PersistEffect(
    this.events, {
    this.thenRun,
    required this.stopAfter,
  });
}

extension EventSourcedContextExtension<ParentMsg> on ActorContext<ParentMsg> {
  ActorRef<C> spawnEventSourced<C, E, S>(
    String name, {
    required String persistenceId,
    required EventJournal journal,
    required S emptyState,
    required CommandHandler<C, E, S> commandHandler,
    required EventHandler<S, E> eventHandler,
    int? snapshotEvery,
    void Function(S recoveredState)? onRecoveryCompleted,
    void Function()? onStop,
  }) {
    return spawn<C>(
      name,
      (ctx) {
        return createEventSourcedBehavior<C, E, S>(
          ctx,
          persistenceId: persistenceId,
          journal: journal,
          emptyState: emptyState,
          commandHandler: commandHandler,
          eventHandler: eventHandler,
          snapshotEvery: snapshotEvery,
          onRecoveryCompleted: onRecoveryCompleted,
          onStop: onStop,
        );
      },
    );
  }
}

extension EventSourcedSystemExtension on ActorSystem {
  ActorRef<C> spawnEventSourced<C, E, S>(
    String name, {
    required String persistenceId,
    required EventJournal journal,
    required S emptyState,
    required CommandHandler<C, E, S> commandHandler,
    required EventHandler<S, E> eventHandler,
    int? snapshotEvery,
    void Function(S recoveredState)? onRecoveryCompleted,
    void Function()? onStop,
  }) {
    return spawn<C>(
      name,
      (ctx) {
        return createEventSourcedBehavior<C, E, S>(
          ctx,
          persistenceId: persistenceId,
          journal: journal,
          emptyState: emptyState,
          commandHandler: commandHandler,
          eventHandler: eventHandler,
          snapshotEvery: snapshotEvery,
          onRecoveryCompleted: onRecoveryCompleted,
          onStop: onStop,
        );
      },
    );
  }
}
