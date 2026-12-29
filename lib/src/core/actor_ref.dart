typedef AnyActorRef = ActorRef<Object?>;

/// A strongly-typed, immutable handle for addressing and sending messages of
/// type [Msg] to an actor.
///
/// Uniquely identifies a specific actor incarnation using Clinger `<creation, index>`
/// causal naming, ensuring that a restarted or newly spawned actor with the same
/// [name] never collides with a previous instance.
final class ActorRef<Msg> {
  static int _nextIdentity = 0;

  /// Human-readable diagnostic name assigned when spawning the actor.
  final String name;

  /// ID of the causal [ActorEvent] during which this actor was spawned, or
  /// `null` if spawned externally at the root level.
  final int? creationEventId;

  /// Monotonic zero-based counter distinguishing multiple actors spawned within
  /// the same causal event (or sequentially at the root level).
  final int spawnIndex;

  final Object _identity;

  /// Creates a unique actor reference with the given diagnostic [name] and
  /// Clinger `<creationEventId, spawnIndex>` causal coordinates.
  ActorRef(
    this.name, {
    this.creationEventId,
    this.spawnIndex = 0,
  }) : _identity = ++_nextIdentity;

  /// Creates a typed [ActorRef<Msg>] view sharing the same underlying identity
  /// and causal coordinates as [source].
  ///
  /// Used internally when adapting untyped proxy or temporary responder actors
  /// (such as supervisors or `ask` handlers) into strongly-typed references.
  ActorRef.castFrom(ActorRef<Object?> source)
      : name = source.name,
        creationEventId = source.creationEventId,
        spawnIndex = source.spawnIndex,
        _identity = source._identity;

  /// Returns the Clinger-style causal coordinate string `<creation, index>`
  /// (for example, `<evt#4, 0>` or `<NIL, 1>` for root-level actors).
  String get coordinate {
    return '<${creationEventId != null ? "evt#$creationEventId" : "NIL"}, $spawnIndex>';
  }

  @override
  int get hashCode {
    return _identity.hashCode;
  }

  @override
  bool operator ==(Object other) {
    return identical(this, other) ||
        (other is ActorRef && identical(_identity, other._identity));
  }

  /// Returns a typed [ActorRef<Res>] view sharing the same underlying identity
  /// and causal coordinates as this reference.
  ActorRef<Res> castTo<Res>() {
    return ActorRef.castFrom(this);
  }

  @override
  String toString() {
    return '$name$coordinate';
  }
}
