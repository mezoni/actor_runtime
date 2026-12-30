import 'dart:collection';

import '../actors.dart';

/// Immutable node representing a single recorded [ActorEvent] and its direct
/// causal descendants (triggered outbound messages and spawned child actors)
/// in a Clinger-style actor event diagram.
///
/// Built by tracing causal parent-child relationships across message
/// deliveries, enabling deterministic inspection, debugging, and assertion of
/// asynchronous message cascades in tests.
final class CausalNode {
  /// The recorded [ActorEvent] (message delivery or lifecycle transition)
  /// represented by this node.
  final ActorEvent event;

  /// Child actors spawned directly during the processing of [event].
  final List<AnyActorRef> spawnedActors;

  /// Direct causal descendant nodes representing outbound messages sent
  /// while processing [event].
  final List<CausalNode> children;

  /// Creates an immutable [CausalNode] for [event] with its direct
  /// [spawnedActors] and causal [children].
  CausalNode({
    required this.event,
    required this.spawnedActors,
    required this.children,
  });
}

/// Non-invasive causal event collector and graph query engine for [ActorSystem]
/// based on Clinger's `<T, M, A, P>` actor event-diagram model (Target,
/// Message, Activator, and Precursor causality).
///
/// Attach [record] to `ActorSystem(onEvent: tracer.record)` (or use
/// `ActorTestKit.tracer`) to capture every message delivery, actor spawn, and
/// lifecycle transition without coupling the core actor runtime to any
/// formatting, assertion, or visualization logic.
///
/// Supports querying causal trees, tracing end-to-end message cascades, and
/// rendering ASCII trees or Mermaid flowcharts for debugging and test
/// diagnostics.
class CausalTracer {
  /// Optional upper bound on the number of [ActorEvent] records retained in
  /// memory.
  ///
  /// When non-null and exceeded, the oldest recorded events are evicted in
  /// FIFO order to bound memory usage during long-running diagnostics.
  final int? maxEvents;

  final ListQueue<ActorEvent> _events = ListQueue<ActorEvent>();

  final Map<int, ActorEvent> _byId = {};

  final Map<int, List<ActorEvent>> _childrenByActivator = {};

  final Map<int, Set<AnyActorRef>> _spawnedByEvent = {};

  final Map<AnyActorRef, List<ActorEvent>> _byTarget = {};

  /// Creates a [CausalTracer] that retains up to [maxEvents] records in memory
  /// (or all events if [maxEvents] is `null`).
  ///
  /// Throws an [ArgumentError] if [maxEvents] is non-null and less than or
  /// equal to zero.
  CausalTracer({this.maxEvents}) {
    if (maxEvents != null && maxEvents! <= 0) {
      throw ArgumentError.value(
        maxEvents,
        'maxEvents',
        'Must be greater than zero.',
      );
    }
  }

  /// Unmodifiable list of all currently retained [ActorEvent] records in
  /// chronological arrival order.
  List<ActorEvent> get events {
    return List.unmodifiable(_events);
  }

  /// Whether no events are currently retained in this tracer.
  bool get isEmpty {
    return _events.isEmpty;
  }

  /// Whether at least one event is currently retained in this tracer.
  bool get isNotEmpty {
    return _events.isNotEmpty;
  }

  /// Total number of [ActorEvent] records currently retained in the trace
  /// buffer.
  int get length {
    return _events.length;
  }

  /// Unmodifiable set of all distinct target actors that received at least one
  /// recorded event in the retained trace.
  Set<AnyActorRef> get observedActors {
    return Set.unmodifiable(_byTarget.keys);
  }

  /// Chronological list of all external root trigger events
  /// (`activatorId == null`) as well as orphaned events whose parent activator
  /// was evicted from the bounded buffer when [maxEvents] was exceeded.
  List<ActorEvent> get rootEvents {
    return List.unmodifiable(_events.where((e) {
      final activator = e.activatorId;
      return activator == null || !_byId.containsKey(activator);
    }));
  }

  /// Reconstructs complete [CausalNode] trees for every retained root trigger
  /// (`activatorId == null`) as well as any orphaned subtrees whose original
  /// parent activator was evicted from the bounded buffer.
  ///
  /// Each returned root node contains its direct `spawnedActors` and nested
  /// causal `children` ordered chronologically by event arrival.
  List<CausalNode> buildAllTrees() {
    final trees = <CausalNode>[];
    for (var i = 0; i < rootEvents.length; i++) {
      final root = rootEvents[i];
      trees.add(_buildNode(root, <int>{}));
    }

    return List.unmodifiable(trees);
  }

  /// Reconstructs a recursive [CausalNode] subtree rooted at the event with
  /// identifier [rootEventId].
  ///
  /// Traverses all direct and transitive causal descendants (outbound
  /// messages and spawned child actors) recorded in the retained buffer.
  /// Returns `null` if [rootEventId] is not present (either never recorded or
  /// already evicted due to [maxEvents]).
  CausalNode? buildTree(int rootEventId) {
    final root = _byId[rootEventId];
    if (root == null) {
      return null;
    }

    return _buildNode(root, <int>{});
  }

  /// Reconstructs the ordered causal ancestor chain starting from the earliest
  /// retained root trigger (or oldest retained ancestor) down to the event
  /// with identifier [eventId] (inclusive).
  ///
  /// Walks `activatorId` links backward from [eventId] until reaching either a
  /// root trigger (`activatorId == null`) or an evicted parent boundary.
  /// Returns an empty list if [eventId] is not currently retained in this
  /// tracer.
  List<ActorEvent> causalChainTo(int eventId) {
    final chain = <ActorEvent>[];
    final visited = <int>{};
    int? currentId = eventId;
    while (currentId != null && visited.add(currentId)) {
      final event = _byId[currentId];
      if (event == null) {
        break;
      }

      chain.add(event);
      currentId = event.activatorId;
    }

    return List.unmodifiable(chain.reversed);
  }

  /// Returns an unmodifiable chronological list of all direct descendant
  /// [ActorEvent] records triggered while processing the event with
  /// identifier [eventId] (`activatorId == eventId`).
  ///
  /// Returns an empty list if [eventId] triggered no outbound messages or is
  /// no longer retained in the trace buffer.
  List<ActorEvent> childrenOf(int eventId) {
    return List.unmodifiable(_childrenByActivator[eventId] ?? const []);
  }

  /// Removes all recorded [ActorEvent] records and clears all internal actor,
  /// spawn, and causal-index lookup tables.
  void clear() {
    _events.clear();
    _byId.clear();
    _childrenByActivator.clear();
    _spawnedByEvent.clear();
    _byTarget.clear();
  }

  /// Looks up a single retained [ActorEvent] by its monotonic [id] in $O(1)$
  /// time, returning `null` if [id] was never recorded or has been evicted.
  ActorEvent? eventById(int id) {
    return _byId[id];
  }

  /// Returns an unmodifiable chronological list of all retained [ActorEvent]
  /// records delivered to [actor] in receipt (`precursorId`) order.
  ///
  /// Returns an empty list if [actor] has no retained events in this tracer.
  List<ActorEvent> forActor(AnyActorRef actor) {
    return List.unmodifiable(_byTarget[actor] ?? const []);
  }

  /// Records a single [ActorEvent] emitted by `ActorSystem.onEvent`, indexing
  /// it by ID, target actor, causal activator, and spawned child references.
  ///
  /// When [maxEvents] is configured and exceeded, evicts the oldest retained
  /// event in FIFO order and purges its entries from internal lookup indices.
  void record(ActorEvent event) {
    if (maxEvents != null && _events.length >= maxEvents!) {
      _evictOldest();
    }

    _events.addLast(event);
    _byId[event.id] = event;

    final activator = event.activatorId;
    if (activator != null) {
      (_childrenByActivator[activator] ??= []).add(event);
    }

    final creationId = event.target.creationEventId;
    if (creationId != null) {
      (_spawnedByEvent[creationId] ??= {}).add(event.target);
    }

    (_byTarget[event.target] ??= []).add(event);
  }

  /// Returns an unmodifiable list of all child actors spawned directly during
  /// the processing of event [eventId] (`creationEventId == eventId`) that
  /// have at least one retained event in this tracer, sorted by their Clinger
  /// causal `spawnIndex`.
  ///
  /// Returns an empty list if no observed child actors were spawned by
  /// [eventId] or if the corresponding events were evicted.
  List<AnyActorRef> spawnedBy(int eventId) {
    final spawned = _spawnedByEvent[eventId];
    if (spawned == null || spawned.isEmpty) {
      return const [];
    }

    final list = spawned.toList()
      ..sort((a, b) {
        return a.spawnIndex.compareTo(b.spawnIndex);
      });

    return List.unmodifiable(list);
  }

  /// Filters retained [ActorEvent] records by optional target, message type, ID
  /// range, and predicate criteria, returning matches in chronological arrival
  /// order.
  ///
  /// All supplied filter arguments are combined with logical `AND`:
  /// - [target]: Matches events delivered to a specific actor (`event.target == target`).
  /// - [messageType]: Matches events whose exact runtime message type equals
  ///   [messageType] (`event.message.runtimeType == messageType`).
  /// - [fromId]: Inclusive lower bound on monotonic `event.id` (`event.id >= fromId`).
  /// - [toId]: Inclusive upper bound on monotonic `event.id` (`event.id <= toId`).
  /// - [predicate]: Optional custom filter evaluated after all built-in criteria.
  List<ActorEvent> where({
    AnyActorRef? target,
    Type? messageType,
    int? fromId,
    int? toId,
    bool Function(ActorEvent event)? predicate,
  }) {
    final Iterable<ActorEvent> source =
        target != null ? (_byTarget[target] ?? const []) : _events;

    return List.unmodifiable(
      source.where((event) {
        if (fromId != null && event.id < fromId) return false;
        if (toId != null && event.id > toId) return false;
        if (messageType != null && event.message.runtimeType != messageType) {
          return false;
        }
        if (predicate != null && !predicate(event)) return false;
        return true;
      }),
    );
  }

  CausalNode _buildNode(ActorEvent event, Set<int> visited) {
    visited.add(event.id);
    final childEvents = childrenOf(event.id);
    final childNodes = <CausalNode>[];
    for (var i = 0; i < childEvents.length; i++) {
      final child = childEvents[i];
      if (!visited.contains(child.id)) {
        childNodes.add(_buildNode(child, visited));
      }
    }

    return CausalNode(
      event: event,
      spawnedActors: spawnedBy(event.id),
      children: List.unmodifiable(childNodes),
    );
  }

  void _evictOldest() {
    final oldest = _events.removeFirst();
    _byId.remove(oldest.id);
    _childrenByActivator.remove(oldest.id);

    final parentId = oldest.activatorId;
    if (parentId != null) {
      final siblings = _childrenByActivator[parentId];
      if (siblings != null) {
        siblings.remove(oldest);
        if (siblings.isEmpty) {
          _childrenByActivator.remove(parentId);
        }
      }
    }

    _spawnedByEvent.remove(oldest.id);
    final actorEvents = _byTarget[oldest.target];
    if (actorEvents != null) {
      actorEvents.remove(oldest);
      if (actorEvents.isEmpty) {
        _byTarget.remove(oldest.target);
      }
    }
  }
}
