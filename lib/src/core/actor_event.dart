import 'actor_ref.dart';

/// Represents a causal arrival event `<T, M, A, P>` in Clinger's Actor Event
/// Diagram.
final class ActorEvent {
  /// Unique monotonic identifier of this arrival event (`E`).
  final int id;

  /// The target actor receiving the message (`T`).
  final AnyActorRef target;

  /// The message payload delivered in this event (`M`).
  final Object? message;

  /// The activator event ID that triggered sending [message] (`A`), or `null`
  /// (`NIL`) for external root triggers.
  final int? activatorId;

  /// The immediately preceding event ID in [target]'s causal history (`P`)—either
  /// the previous message processed by [target] or its creation event ID—or
  /// `null` (`NIL`) for a root actor's first event.
  final int? precursorId;

  /// Creates an immutable causal [ActorEvent] record with `<T, M, A, P>`
  /// lineage coordinates.
  ActorEvent({
    required this.id,
    required this.target,
    required this.message,
    required this.activatorId,
    required this.precursorId,
  });

  @override
  String toString() {
    return 'Event #$id <T: $target, M: ${message.runtimeType}, A: ${activatorId ?? "NIL"}, P: ${precursorId ?? "NIL"}>';
  }
}
