import 'actor_ref.dart';

/// DeathWatch notification payload delivered to a watcher when a monitored
/// actor ([ref]) terminates with [reason].
final class ActorTerminated<Msg> {
  /// Reference to the actor that terminated.
  final ActorRef<Msg> ref;

  /// Root cause explaining why [ref] stopped or crashed.
  final TerminationReason reason;

  /// Creates a termination signal for [ref] with the given [reason].
  const ActorTerminated(this.ref, this.reason);

  @override
  String toString() {
    return 'ActorTerminated($ref, $reason)';
  }
}

/// Termination reason indicating that the actor failed with an unhandled
/// exception ([error]) during initialization or message processing.
final class Crashed extends TerminationReason {
  /// The uncaught error or exception thrown by the actor.
  final Object error;

  /// Stack trace captured at the point where [error] was thrown.
  final StackTrace stackTrace;

  /// Creates a crash termination reason with the captured [error] and
  /// [stackTrace].
  const Crashed(this.error, this.stackTrace);

  @override
  String toString() {
    return 'Crashed($error)';
  }
}

/// Termination reason indicating that the actor was stopped externally rather
/// than returning [Behavior.stopped] on its own.
final class ForcefullyStopped extends TerminationReason {
  /// Specific external trigger that initiated termination.
  final StopCause cause;

  /// Creates a forced-stop termination reason with the given [cause].
  const ForcefullyStopped(this.cause);

  @override
  String toString() {
    return 'ForcefullyStopped(${cause.name})';
  }
}

/// Specific cause when an actor is terminated externally rather than stopping itself.
enum StopCause {
  /// Stopped explicitly via `ActorSystem.stop` or `ActorContext.stop`.
  manual,

  /// Stopped automatically because its parent actor terminated.
  parentStopped,

  /// Stopped automatically because its `idleTimeout` expired.
  idleTimeout,
}

/// The actor stopped itself cleanly by returning [Behavior.stopped].
final class StoppedGracefully extends TerminationReason {
  /// Creates a graceful-stop termination reason.
  const StoppedGracefully();

  @override
  String toString() {
    return 'StoppedGracefully';
  }
}

/// Sealed base hierarchy describing why an actor terminated.
///
/// Exhaustively pattern-match on [StoppedGracefully], [ForcefullyStopped], and
/// [Crashed] in DeathWatch handlers and supervisors.
sealed class TerminationReason {
  /// Base constant constructor for termination reasons.
  const TerminationReason();
}
