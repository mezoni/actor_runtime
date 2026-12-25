import 'dart:collection';

import '../actors.dart';

/// Immutable node representing a single event and its causal descendants
/// (triggered messages and spawned child actors) in Clinger's event diagram.
final class CausalNode {
  final ActorEvent event;

  final List<AnyActorRef> spawnedActors;

  final List<CausalNode> children;

  CausalNode({
    required this.event,
    required this.spawnedActors,
    required this.children,
  });
}

/// Non-invasive event collector and graph query engine for [ActorSystem].
///
/// Pass [record] to `ActorSystem(onEvent: tracer.record)` to capture causal
/// `<T, M, A, P>` relationships without coupling the core runtime to any
/// formatting or visualization logic.
class CausalTracer {
  /// Optional upper bound on retained events (FIFO eviction when exceeded).
  final int? maxEvents;

  final ListQueue<ActorEvent> _events = ListQueue<ActorEvent>();

  final Map<int, ActorEvent> _byId = {};

  final Map<int, List<ActorEvent>> _childrenByActivator = {};

  final Map<int, Set<AnyActorRef>> _spawnedByEvent = {};

  final Map<AnyActorRef, List<ActorEvent>> _byTarget = {};

  CausalTracer({this.maxEvents}) {
    if (maxEvents != null && maxEvents! <= 0) {
      throw ArgumentError.value(
        maxEvents,
        'maxEvents',
        'Must be greater than zero.',
      );
    }
  }

  /// All retained events in chronological arrival order.
  List<ActorEvent> get events {
    return List.unmodifiable(_events);
  }

  bool get isEmpty {
    return _events.isEmpty;
  }

  bool get isNotEmpty {
    return _events.isNotEmpty;
  }

  /// Total number of currently retained events.
  int get length {
    return _events.length;
  }

  /// All distinct actors that received at least one recorded event.
  Set<AnyActorRef> get observedActors {
    return Set.unmodifiable(_byTarget.keys);
  }

  /// All external root triggers (`activatorId == null`) and orphaned events
  /// whose activator was evicted from the retained buffer.
  List<ActorEvent> get rootEvents {
    return List.unmodifiable(_events.where((e) {
      final activator = e.activatorId;
      return activator == null || !_byId.containsKey(activator);
    }));
  }

  /// Builds [CausalNode] trees for all retained root triggers (including
  /// orphaned subtrees whose original parent was evicted).
  List<CausalNode> buildAllTrees() {
    final trees = <CausalNode>[];
    for (var i = 0; i < rootEvents.length; i++) {
      final root = rootEvents[i];
      trees.add(_buildNode(root, <int>{}));
    }

    return List.unmodifiable(trees);
  }

  /// Builds a recursive [CausalNode] subtree rooted at [rootEventId].
  ///
  /// Returns `null` if [rootEventId] is not recorded.
  CausalNode? buildTree(int rootEventId) {
    final root = _byId[rootEventId];
    if (root == null) {
      return null;
    }

    return _buildNode(root, <int>{});
  }

  /// Reconstructs the causal ancestor chain from the earliest retained root
  /// trigger down to [eventId].
  ///
  /// Returns an empty list if [eventId] is not present in the tracer.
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

  /// Returns all direct events triggered by [eventId] (`activatorId == eventId`).
  List<ActorEvent> childrenOf(int eventId) {
    return List.unmodifiable(_childrenByActivator[eventId] ?? const []);
  }

  /// Clears all recorded events and internal indices.
  void clear() {
    _events.clear();
    _byId.clear();
    _childrenByActivator.clear();
    _spawnedByEvent.clear();
    _byTarget.clear();
  }

  /// Looks up a single event by its monotonic [id] in $O(1)$ time.
  ActorEvent? eventById(int id) {
    return _byId[id];
  }

  /// Returns all events delivered to [actor] in receipt (`precursorId`) order.
  List<ActorEvent> forActor(AnyActorRef actor) {
    return List.unmodifiable(_byTarget[actor] ?? const []);
  }

  /// Records a single [ActorEvent] emitted by [ActorSystem.onEvent].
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

  /// Returns all child actors spawned during [eventId] (`creationEventId == eventId`)
  /// that received at least one recorded event, sorted by their Clinger `spawnIndex`.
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

  /// Filters recorded events by optional criteria.
  ///
  /// - [target]: matches events sent to a specific actor.
  /// - [messageType]: matches `event.message.runtimeType == messageType`.
  /// - [fromId] / [toId]: inclusive event ID range bounds.
  /// - [predicate]: custom filter callback.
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
