import 'actor_context.dart';

String defaultChildName(String baseName, int generation) {
  return '$baseName-$generation';
}

/// Type-erased alias for a [Behavior] accepting any message type.
typedef AnyBehavior = Behavior<Object?>;

typedef BehaviorFactory<Msg> = Behavior<Msg> Function(ActorContext<Msg> ctx);

/// Callback signature customizing the actor name assigned to each spawned
/// child incarnation during supervision.
///
/// Receives the configured [baseName] and the 0-based (or 1-based) [generation]
/// counter incremented on each restart, returning the unique name passed to
/// `ctx.spawn`.
typedef ChildNameBuilder = String Function(String baseName, int generation);

/// Defines how an actor reacts to an incoming message of type [Msg] and
/// determines its next state transition.
///
/// Functional behaviors model state as immutable closures returning either a
/// new [Behavior] instance for the next state or a control directive such as
/// [Behavior.same], [Behavior.ignored], [Behavior.unhandled], or
/// [Behavior.stopped].
final class Behavior<Msg> {
  static final Behavior<Never> _stoppedInstance =
      Behavior<Never>._internal(BehaviorKind.stopped);

  static final Behavior<Never> _sameInstance =
      Behavior<Never>._internal(BehaviorKind.same);

  static final Behavior<Never> _ignoredInstance =
      Behavior<Never>._internal(BehaviorKind.ignored);

  static final Behavior<Never> _unhandledInstance =
      Behavior<Never>._internal(BehaviorKind.unhandled);

  final Behavior<Msg> Function(Msg message) _fn;

  /// Semantic classification of this behavior (active handler vs. control
  /// directive such as [Behavior.same] or [Behavior.stopped]).
  final BehaviorKind kind;

  /// Creates an active [Behavior] driven by the message-handling function [fn].
  Behavior(Behavior<Msg> Function(Msg message) fn)
      : _fn = fn,
        kind = BehaviorKind.active;

  Behavior._internal(this.kind) : _fn = _voidAction;

  /// Whether this behavior is a terminal directive ([Behavior.stopped]).
  bool get isStopped {
    return kind == BehaviorKind.stopped;
  }

  /// Synchronously evaluates this behavior against a strongly-typed [message]
  /// and returns the resulting next [Behavior].
  Behavior<Msg> invoke(Msg message) {
    return _fn(message);
  }

  /// Evaluates this behavior against an untyped [message], casting it to [Msg].
  ///
  /// Used internally by the runtime dispatcher to invoke heterogeneously typed
  /// actors without triggering invariant generic cast errors.
  AnyBehavior invokeDynamic(Object? message) {
    return _fn(message as Msg);
  }

  /// Intentionally ignores the message without changing behavior or logging a warning.
  static Behavior<Never> ignored() {
    return _ignoredInstance;
  }

  /// Keeps the current behavior unchanged without triggering exit hooks.
  static Behavior<Never> same() {
    return _sameInstance;
  }

  /// Creates a terminal behavior indicating that the actor has stopped.
  static Behavior<Never> stopped() {
    return _stoppedInstance;
  }

  /// Keeps the current behavior unchanged and logs an unhandled-message warning.
  static Behavior<Never> unhandled() {
    return _unhandledInstance;
  }

  static Behavior<Never> _voidAction(Object? _) {
    return _stoppedInstance;
  }
}

/// Classifies the runtime effect of a [Behavior] returned by a message handler.
enum BehaviorKind {
  /// Active behavior with a message handler function.
  active,

  /// Keeps the current behavior unchanged without triggering exit hooks.
  same,

  /// Intentionally ignores the message without logging a warning.
  ignored,

  /// Keeps the current behavior unchanged and logs an unhandled warning.
  unhandled,

  /// Terminal behavior indicating that the actor has stopped.
  stopped,
}
