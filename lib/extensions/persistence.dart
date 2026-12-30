import '../actors.dart';

/// Creates an Event-Sourced [Behavior] backed by [journal] for a persistent
/// entity identified by [persistenceId].
///
/// Before processing any commands of type [Cmd], the behavior performs state
/// recovery synchronously inside [ctx]:
/// 1. Loads the latest [StateSnapshot] for [persistenceId] from [journal],
///    falling back to [emptyState] at sequence number `0` if none exists.
/// 2. Reads all persisted events starting at `sequenceNr + 1` and folds them
///    sequentially into the state via [eventHandler].
/// 3. Invokes [onRecoveryCompleted] (if provided) with the reconstructed state.
///
/// For each subsequent command [Cmd], [commandHandler] evaluates the current
/// state and returns an [Effect] describing the resulting transition:
/// - Appends any emitted events of type [Event] to [journal] with monotonically
///   increasing sequence numbers before applying them to state via
///   [eventHandler].
/// - Automatically persists a new [StateSnapshot] whenever [snapshotEvery]
///   events have been processed since the last snapshot (if configured).
/// - Executes any post-persist side effects attached to the [Effect] once
///   persistence succeeds.
/// - Invokes [onStop] (if provided) when the actor terminates.
Behavior<Cmd> createEventSourcedBehavior<Cmd, Event, State>(
  ActorContext<Cmd> ctx, {
  required String persistenceId,
  required EventJournal journal,
  required State emptyState,
  required CommandHandler<Cmd, Event, State> commandHandler,
  required EventHandler<State, Event> eventHandler,
  int? snapshotEvery,
  void Function(State recoveredState)? onRecoveryCompleted,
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

  final machine = _EventSourcedMachine<Cmd, Event, State>(
    ctx,
    persistenceId: persistenceId,
    journal: journal,
    emptyState: emptyState,
    commandHandler: commandHandler,
    eventHandler: eventHandler,
    snapshotEvery: snapshotEvery,
  );

  if (onStop != null) {
    ctx.onStop(onStop);
  }

  machine.recover(onRecoveryCompleted);
  return Behavior<Cmd>(machine.handleCommand);
}

/// Function signature evaluating an incoming [command] against the current
/// [state] and returning an [Effect] describing which events to persist and
/// what side effects to execute.
///
/// Receives the actor's [ctx] so commands can inspect actor metadata, send
/// replies, or schedule messages, while keeping state mutations strictly
/// confined to persisted events folded by [EventHandler].
typedef CommandHandler<Cmd, Event, State> = Effect<Event, State> Function(
  ActorContext<Cmd> ctx,
  State state,
  Cmd command,
);

/// Pure, deterministic domain reducer that folds a single persisted [event]
/// into the current [state] to produce the next [State].
///
/// Must be free of side effects (no I/O, timers, or message sending), as it
/// is invoked both during live command processing and during state recovery
/// replay from an [EventJournal].
typedef EventHandler<State, Event> = State Function(State state, Event event);

/// Declarative effect returned by an event-sourced [CommandHandler] describing
/// how a command modifies persisted history, actor state, and lifecycle.
///
/// Use the static factories ([persist], [persistAll], [none], and [stop]) to
/// express state transitions declaratively while guaranteeing that events are
/// durably written to the [EventJournal] before state updates or post-persist
/// side effects (`thenRun`) execute.
sealed class Effect<Event, State> {
  /// Base constructor for [Effect] subtypes.
  const Effect();

  /// Leaves state unchanged without appending any events to the journal,
  /// optionally executing [thenRun] with the current [S] state.
  ///
  /// Useful for read-only queries, validation rejections, or commands that
  /// only trigger outbound replies without mutating domain state.
  static Effect<E, S> none<E, S>({
    void Function(S currentState)? thenRun,
  }) {
    return _NoneEffect<E, S>(thenRun: thenRun, stopAfter: false);
  }

  /// Appends a single [event] to the [EventJournal], folds it into state via
  /// [EventHandler], and optionally executes [thenRun] with the resulting
  /// [State] once persistence succeeds.
  static Effect<Event, State> persist<Event, State>(
    Event event, {
    void Function(State newState)? thenRun,
  }) {
    return _PersistEffect<Event, State>([event],
        thenRun: thenRun, stopAfter: false);
  }

  /// Atomically appends multiple [events] in order to the [EventJournal],
  /// folds each event sequentially into state via [EventHandler], and
  /// optionally executes [thenRun] with the final [State] once persistence
  /// succeeds.
  static Effect<Event, State> persistAll<Event, State>(
    List<Event> events, {
    void Function(State newState)? thenRun,
  }) {
    return _PersistEffect<Event, State>(events,
        thenRun: thenRun, stopAfter: false);
  }

  /// Stops the actor gracefully without appending any new events to the
  /// journal, optionally executing [thenRun] with the current [State] right
  /// before termination.
  static Effect<Event, State> stop<Event, State>({
    void Function(State currentState)? thenRun,
  }) {
    return _NoneEffect<Event, State>(thenRun: thenRun, stopAfter: true);
  }
}

/// Synchronous storage contract for Event Sourcing journals and snapshots.
///
/// Decouples event-sourced actor behaviors from the underlying persistence
/// backend (such as in-memory stores for testing or file-backed JSONL
/// journals in production), providing atomic event appending, ordered event
/// replay, and state snapshotting per `persistenceId`.
abstract interface class EventJournal {
  /// Atomically appends [envelopes] to the event log for [persistenceId].
  ///
  /// Each [PersistedEnvelope] carries a monotonically increasing
  /// `sequenceNr` used to preserve strict causal ordering during recovery.
  void appendAll<Event>(
      String persistenceId, List<PersistedEnvelope<Event>> envelopes);

  /// Loads the most recent [StateSnapshot] saved for [persistenceId], or
  /// returns `null` if no snapshot exists yet.
  ///
  /// When present, recovery can start from `snapshot.sequenceNr + 1` rather
  /// than replaying the entire event history from sequence `1`.
  StateSnapshot<State>? loadLatestSnapshot<State>(String persistenceId);

  /// Reads all persisted events for [persistenceId] with a sequence number
  /// greater than or equal to [fromSequenceNr] (inclusive), ordered by
  /// ascending sequence number.
  ///
  /// Returns an empty list if no events match the given range.
  List<PersistedEnvelope<Event>> readEvents<Event>(
    String persistenceId, {
    int fromSequenceNr = 1,
  });

  /// Persists a point-in-time state [snapshot] for `snapshot.persistenceId`
  /// to accelerate future actor recovery.
  void saveSnapshot<State>(StateSnapshot<State> snapshot);
}

/// In-memory [EventJournal] implementation storing events and snapshots in
/// RAM without disk or network I/O.
///
/// Ideal for fast unit tests, deterministic event replay, and local
/// prototyping. All stored events and snapshots are kept per `persistenceId`
/// in process memory and are lost when the instance is discarded or the
/// process exits.
class InMemoryEventJournal implements EventJournal {
  final Map<String, List<PersistedEnvelope<Object?>>> _events = {};

  final Map<String, StateSnapshot<Object?>> _snapshots = {};

  @override
  void appendAll<Event>(
    String persistenceId,
    List<PersistedEnvelope<Event>> envelopes,
  ) {
    if (envelopes.isEmpty) {
      return;
    }

    (_events[persistenceId] ??= []).addAll(envelopes);
  }

  /// Returns an unmodifiable view of all raw [PersistedEnvelope]s recorded for
  /// [persistenceId], ordered from oldest to newest.
  ///
  /// Primarily intended for test assertions, debugging, and audit inspection.
  /// Returns an empty list if no events have been appended for [persistenceId].
  List<PersistedEnvelope<Event>> inspect<Event>(String persistenceId) {
    final list = _events[persistenceId] ?? const [];
    return List.unmodifiable(list.cast<PersistedEnvelope<Event>>());
  }

  @override
  StateSnapshot<State>? loadLatestSnapshot<State>(String persistenceId) {
    final snap = _snapshots[persistenceId];
    if (snap == null) {
      return null;
    }

    return StateSnapshot<State>(
      persistenceId: snap.persistenceId,
      sequenceNr: snap.sequenceNr,
      state: snap.state as State,
      timestamp: snap.timestamp,
    );
  }

  @override
  List<PersistedEnvelope<Event>> readEvents<Event>(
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
          .cast<PersistedEnvelope<Event>>(),
    );
  }

  @override
  void saveSnapshot<State>(StateSnapshot<State> snapshot) {
    _snapshots[snapshot.persistenceId] = snapshot;
  }
}

/// Immutable envelope wrapping a persisted domain [event] along with its
/// entity identifier, sequence number, monotonic timestamp, and optional
/// causal trace metadata (`<T, M, A, P>`).
final class PersistedEnvelope<Event> {
  /// Identifier of the persistent entity stream this event belongs to.
  final String persistenceId;

  /// Strictly increasing 1-based sequence number of [event] within
  /// [persistenceId]'s stream, used to order replay and detect gaps.
  final int sequenceNr;

  /// Domain event payload recorded in the journal.
  final Event event;

  /// Monotonic elapsed timestamp recorded when [event] was persisted.
  final Duration timestamp;

  /// Optional causal [ActorEvent] metadata linking this persisted event to
  /// the message or actor interaction that produced it (`<T, M, A, P>`).
  final ActorEvent? causalEvent;

  /// Creates an immutable [PersistedEnvelope] recording [event] at
  /// [sequenceNr] for [persistenceId].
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

/// Immutable point-in-time snapshot of an event-sourced actor's [state] at
/// [sequenceNr].
///
/// Used by [EventJournal] to truncate recovery replay: instead of replaying
/// every historical event from sequence `1`, recovery loads the latest
/// [StateSnapshot] and replays only events with sequence numbers strictly
/// greater than [sequenceNr].
final class StateSnapshot<State> {
  /// Identifier of the persistent entity stream this snapshot belongs to.
  final String persistenceId;

  /// Sequence number of the last domain event already reflected in [state].
  ///
  /// During recovery, event replay resumes at `sequenceNr + 1`.
  final int sequenceNr;

  /// Captured domain state value at [sequenceNr].
  final State state;

  /// Monotonic elapsed timestamp recorded when this snapshot was created.
  final Duration timestamp;

  /// Creates an immutable [StateSnapshot] capturing [state] at [sequenceNr]
  /// for [persistenceId].
  StateSnapshot({
    required this.persistenceId,
    required this.sequenceNr,
    required this.state,
    required this.timestamp,
  });
}

final class _EventSourcedMachine<Cmd, Event, State> {
  final ActorContext<Cmd> ctx;
  final String persistenceId;
  final EventJournal journal;
  final CommandHandler<Cmd, Event, State> commandHandler;
  final EventHandler<State, Event> eventHandler;
  final int? snapshotEvery;
  State _state;
  int _sequenceNr = 0;
  int _lastSnapshotSeqNr = 0;

  _EventSourcedMachine(
    this.ctx, {
    required this.persistenceId,
    required this.journal,
    required State emptyState,
    required this.commandHandler,
    required this.eventHandler,
    required this.snapshotEvery,
  }) : _state = emptyState;

  Behavior<Cmd> handleCommand(Cmd command) {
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

  void recover(void Function(State recoveredState)? onRecoveryCompleted) {
    final snapshot = journal.loadLatestSnapshot<State>(persistenceId);
    if (snapshot != null) {
      _state = snapshot.state;
      _sequenceNr = snapshot.sequenceNr;
      _lastSnapshotSeqNr = snapshot.sequenceNr;
    }

    final replayed = journal.readEvents<Event>(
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

  void _persistEvents(List<Event> events) {
    final now = ctx.system.now;
    final causal = ctx.currentEvent;
    final envelopes = <PersistedEnvelope<Event>>[];
    for (var i = 0; i < events.length; i++) {
      final event = events[i];
      _sequenceNr++;
      envelopes.add(
        PersistedEnvelope<Event>(
          persistenceId: persistenceId,
          sequenceNr: _sequenceNr,
          event: event,
          timestamp: now,
          causalEvent: causal,
        ),
      );

      _state = eventHandler(_state, event);
    }

    journal.appendAll<Event>(persistenceId, envelopes);
    final interval = snapshotEvery;
    if (interval != null && (_sequenceNr - _lastSnapshotSeqNr) >= interval) {
      _lastSnapshotSeqNr = _sequenceNr;
      journal.saveSnapshot(
        StateSnapshot<State>(
          persistenceId: persistenceId,
          sequenceNr: _sequenceNr,
          state: _state,
          timestamp: now,
        ),
      );
    }
  }
}

final class _NoneEffect<Event, State> extends Effect<Event, State> {
  final void Function(State currentState)? thenRun;
  final bool stopAfter;

  _NoneEffect({
    this.thenRun,
    required this.stopAfter,
  });
}

final class _PersistEffect<Event, State> extends Effect<Event, State> {
  final List<Event> events;
  final void Function(State newState)? thenRun;
  final bool stopAfter;

  _PersistEffect(
    this.events, {
    this.thenRun,
    required this.stopAfter,
  });
}

/// Convenience extension on [ActorContext] for spawning supervised child
/// event-sourced actors from inside a parent actor's [Behavior].
extension EventSourcedContextExtension<Msg> on ActorContext<Msg> {
  /// Spawns a child event-sourced actor named [name] owned by this actor
  /// (`self`) and backed by [journal] under [persistenceId].
  ///
  /// Upon startup, the actor automatically recovers its state before
  /// processing incoming commands of type [Cmd]:
  /// 1. Loads the latest [StateSnapshot] from [journal] (falling back to
  ///    [emptyState] with sequence number `0` if none exists).
  /// 2. Replays all persisted events after the snapshot through [eventHandler]
  ///    to reconstruct the latest [State].
  /// 3. Invokes [onRecoveryCompleted] (if provided) with the recovered state.
  ///
  /// For each subsequent command [Cmd], [commandHandler] produces an [Effect]
  /// describing events to append to [journal] before updating state via
  /// [eventHandler] and executing side effects:
  /// - [snapshotEvery]: Optional event interval at which a [StateSnapshot] is
  ///   automatically saved to [journal] to bound future recovery replay time.
  /// - [onStop]: Optional cleanup callback invoked when the child actor stops.
  ///
  /// Returns a typed [ActorRef] for sending commands of type [Cmd] to the
  /// spawned entity.
  ActorRef<Cmd> spawnEventSourced<Cmd, Event, State>(
    String name, {
    required String persistenceId,
    required EventJournal journal,
    required State emptyState,
    required CommandHandler<Cmd, Event, State> commandHandler,
    required EventHandler<State, Event> eventHandler,
    int? snapshotEvery,
    void Function(State recoveredState)? onRecoveryCompleted,
    void Function()? onStop,
  }) {
    return spawn<Cmd>(
      name,
      (ctx) {
        return createEventSourcedBehavior<Cmd, Event, State>(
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

/// Convenience extension on [ActorSystem] for spawning root event-sourced
/// actors at the top level of the actor hierarchy.
extension EventSourcedSystemExtension on ActorSystem {
  /// Spawns a root event-sourced actor named [name] backed by [journal] under
  /// [persistenceId].
  ///
  /// Because it is spawned directly on this [ActorSystem], the actor runs as a
  /// top-level entity governed by the system's root supervision strategy. Upon
  /// startup, it automatically recovers its state before accepting commands of
  /// type [Cmd]:
  /// 1. Loads the latest [StateSnapshot] from [journal] (or starts from
  ///    [emptyState] at sequence number `0` if none exists).
  /// 2. Replays all subsequent persisted events from [journal] through
  ///    [eventHandler] to rebuild the current [State].
  /// 3. Invokes [onRecoveryCompleted] (if provided) with the recovered state.
  ///
  /// Each incoming command [Cmd] is evaluated by [commandHandler] to produce an
  /// [Effect] specifying which events to append to [journal], how to fold them
  /// into state via [eventHandler], and which side effects to run:
  /// - [snapshotEvery]: Optional event interval at which a [StateSnapshot] is
  ///   automatically persisted to [journal] to bound recovery replay length.
  /// - [onStop]: Optional cleanup callback invoked when the actor terminates.
  ///
  /// Returns a typed [ActorRef] for sending commands of type [Cmd] to the actor.
  ActorRef<Cmd> spawnEventSourced<Cmd, Event, State>(
    String name, {
    required String persistenceId,
    required EventJournal journal,
    required State emptyState,
    required CommandHandler<Cmd, Event, State> commandHandler,
    required EventHandler<State, Event> eventHandler,
    int? snapshotEvery,
    void Function(State recoveredState)? onRecoveryCompleted,
    void Function()? onStop,
  }) {
    return spawn<Cmd>(
      name,
      (ctx) {
        return createEventSourcedBehavior<Cmd, Event, State>(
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
