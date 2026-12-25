import 'actor_context.dart';

String defaultChildName(String baseName, int generation) =>
    '$baseName-$generation';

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

  /// Optional hook invoked whenever the actor transitions out of this behavior
  /// instance into a new behavior instance (including re-entering the same state
  /// function with updated parameters) or when the actor stops.
  ///
  /// Not invoked when returning [Behavior.same], [Behavior.ignored], or
  /// [Behavior.unhandled].
  final void Function()? onExit;

  /// Optional cleanup hook invoked once when the actor permanently terminates,
  /// guaranteed to run *after* all child actors spawned via
  /// [ActorContext.spawn] have been stopped.
  final void Function()? onStop;

  bool _isExitCalled = false;

  bool _isStopCalled = false;

  /// Creates an active [Behavior] driven by the message-handling function [fn],
  /// with optional [onExit] state-transition and [onStop] termination hooks.
  Behavior(Behavior<Msg> Function(Msg message) fn, {this.onExit, this.onStop})
      : _fn = fn,
        kind = BehaviorKind.active;

  Behavior._internal(this.kind)
      : _fn = _voidAction,
        onExit = null,
        onStop = null;

  /// Whether this behavior is a terminal directive ([Behavior.stopped]).
  bool get isStopped => kind == BehaviorKind.stopped;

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

  /// Invokes [behavior]'s [onExit] cleanup hook at most once.
  static void exit(AnyBehavior behavior) {
    final onExit = behavior.onExit;
    if (onExit == null || behavior._isExitCalled) {
      return;
    }

    behavior._isExitCalled = true;
    onExit();
  }

  /// Intentionally ignores the message without changing behavior or logging a warning.
  static Behavior<Never> ignored() => _ignoredInstance;

  /// Keeps the current behavior unchanged without triggering [onExit].
  static Behavior<Never> same() => _sameInstance;

  /// Invokes [behavior]'s [onStop] cleanup hook at most once.
  static void stop(AnyBehavior behavior) {
    final onStop = behavior.onStop;
    if (onStop == null || behavior._isStopCalled) {
      return;
    }

    behavior._isStopCalled = true;
    onStop();
  }

  /// Creates a terminal behavior indicating that the actor has stopped.
  static Behavior<Never> stopped() => _stoppedInstance;

  /// Keeps the current behavior unchanged and logs an unhandled-message warning.
  static Behavior<Never> unhandled() => _unhandledInstance;

  static Behavior<Never> _voidAction(Object? _) => _stoppedInstance;
}

/// Classifies the runtime effect of a [Behavior] returned by a message handler.
enum BehaviorKind {
  /// Active behavior with a message handler function.
  active,

  /// Keeps the current behavior unchanged without triggering `onExit`.
  same,

  /// Intentionally ignores the message without logging a warning.
  ignored,

  /// Keeps the current behavior unchanged and logs an unhandled warning.
  unhandled,

  /// Terminal behavior indicating that the actor has stopped.
  stopped,
}
