import 'dart:async';

import 'package:meta/meta.dart';

import 'actor_event.dart';
import 'actor_ref.dart';
import 'actor_system.dart';
import 'behavior.dart';
import 'message_envelope.dart';
import 'scheduler.dart';
import 'termination.dart';

/// Execution context injected into an actor's factory upon creation.
final class ActorContext<Msg> {
  final ActorRef<Msg> self;

  final ActorSystem system;

  List<void Function()>? _stopListeners;

  ActorContext(this.self, this.system);

  /// Returns an unmodifiable view of currently active child actors.
  Set<AnyActorRef> get children {
    return system.childrenOf(self);
  }

  /// The causal [ActorEvent] currently being processed by this actor, if any.
  ActorEvent? get currentEvent {
    return system.currentEvent;
  }

  /// Underlying timer and task execution engine used for all asynchronous
  /// message deliveries and idle watchdogs (defaults to [DefaultScheduler]).
  Scheduler get scheduler {
    return system.scheduler;
  }

  /// Sends a [request] message of type [TargetMsg] to [target] and expects a
  /// reply of type [Res], invoking [onDone] upon receiving the response or
  /// [onError] if the request fails.
  ///
  /// Spawns a temporary child responder actor (`ActorRef<Res>`) owned by [self]
  /// as an intermediary to receive the reply, automatically aborting the
  /// request if [self] stops. Reports a [TimeoutException] to [onError] if
  /// [target] does not reply within [timeout], or a [StateError] if [target]
  /// terminates before replying.
  void ask<TargetMsg, Res>(
    ActorRef<TargetMsg> target,
    MessageEnvelope<TargetMsg, Res> request, {
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    required Duration timeout,
  }) {
    system.ask<TargetMsg, Res>(
      target,
      request,
      parent: self,
      timeout: timeout,
      onDone: onDone,
      onError: onError,
    );
  }

  /// Invokes and clears all registered [onStop] listeners, collecting any
  /// thrown errors so that every listener runs to completion.
  ///
  /// Returns `null` when all listeners succeed, or a list of `(error, stackTrace)`
  /// records for each failed listener.
  @internal
  List<(Object, StackTrace)>? fireStop() {
    final listeners = _stopListeners;
    if (listeners == null) {
      return null;
    }

    _stopListeners = null;
    List<(Object, StackTrace)>? errors;
    for (var i = 0; i < listeners.length; i++) {
      try {
        listeners[i]();
      } on Object catch (error, stackTrace) {
        (errors ??= []).add((error, stackTrace));
      }
    }

    return errors;
  }

  /// Registers a [callback] to be invoked when the actor terminates permanently.
  ///
  /// Every registered listener is guaranteed to execute during actor shutdown
  /// even if an earlier listener throws. Returns an idempotent disposer function
  /// that removes the listener early if it has not yet fired.
  ///
  /// Throws a [StateError] if the actor is no longer alive.
  void Function() onStop(void Function() callback) {
    if (!system.isAlive(self)) {
      throw StateError('Cannot register onStop listener on a stopped actor.');
    }

    final listeners = _stopListeners ??= [];
    listeners.add(callback);
    return () {
      listeners.remove(callback);
    };
  }

  /// Schedules a single [message] to be delivered to [self] after [delay].
  ///
  /// Preserves the causal activator event ID of the currently executing message
  /// and automatically cancels the returned [Timer] if this actor terminates
  /// before [delay] elapses.
  Timer scheduleSelf(Msg message, Duration delay) {
    return system.scheduleOnce(self, message, delay);
  }

  /// Asynchronously sends [message] to [target] after [delay] (defaults to
  /// [Duration.zero]).
  ///
  /// Preserves the causal activator event ID of the currently executing message
  /// and guarantees per-sender FIFO delivery ordering for messages sent with
  /// equal delays. If [target] has already terminated, the message is safely
  /// dropped and logged as a dead letter without throwing.
  void send<T>(
    ActorRef<T> target,
    T message, {
    Duration delay = Duration.zero,
  }) {
    system.send(target, message, delay: delay);
  }

  /// Asynchronously sends each message in [messages] to [target] in iteration
  /// order after [delay] (defaults to [Duration.zero]).
  ///
  /// Preserves the causal activator event ID of the currently executing message
  /// and guarantees that all messages arrive at [target] in exact FIFO order.
  void sendAll<T>(
    ActorRef<T> target,
    Iterable<T> messages, {
    Duration delay = Duration.zero,
  }) {
    for (final message in messages) {
      system.send(target, message, delay: delay);
    }
  }

  /// Spawns a child actor named [name] owned by this actor ([self]), using
  /// [factory] to initialize its initial [Behavior].
  ///
  /// The child shares the lifecycle of [self] and is automatically terminated
  /// (bottom-up, firing `onExit` and `onStop`) when [self] stops. If
  /// [idleTimeout] is specified, the child automatically terminates if it
  /// receives no messages for that duration.
  ///
  /// Throws a [StateError] if [self] has already terminated.
  ActorRef<ChildMsg> spawn<ChildMsg>(
    String name,
    BehaviorFactory<ChildMsg> factory, {
    Duration? idleTimeout,
  }) {
    return system.spawnChild(
      parent: self,
      name: name,
      factory: factory,
      idleTimeout: idleTimeout,
    );
  }

  /// Forcefully stops [target] and all of its active child actors (bottom-up),
  /// firing their `onExit` and `onStop` cleanup hooks.
  ///
  /// Has no effect if [target] has already terminated.
  void stop(AnyActorRef target) {
    system.stop(target);
  }

  /// Forcefully stops all currently active child actors owned by this actor
  /// ([self]), firing their `onExit` and `onStop` cleanup hooks.
  ///
  /// Does not terminate [self] itself.
  void stopAllChildren() {
    final currentChildren = children;
    if (currentChildren.isEmpty) {
      return;
    }

    final snapshot = currentChildren.toList(growable: false);
    for (var i = 0; i < snapshot.length; i++) {
      system.stop(snapshot[i]);
    }
  }

  /// Monitors [target] and delivers the message produced by [onTerminated]
  /// to this actor's mailbox when [target] stops or crashes, returning a
  /// disposer function that cancels the subscription.
  ///
  /// Throws an [ArgumentError] if [target] is this actor ([self]).
  ///
  /// **Mapper contract:** [onTerminated] executes synchronously outside this
  /// actor's message-processing turn when [target] terminates. Keep it a pure,
  /// side-effect-free transformation into [Msg]—do not mutate actor state or
  /// throw exceptions inside [onTerminated]. Perform all reactions (including
  /// rethrowing/escalating errors) inside the actor's [Behavior] upon receiving
  /// the mapped message.
  void Function() watch<TargetMsg>({
    required ActorRef<TargetMsg> target,
    required Msg Function(ActorTerminated<TargetMsg> terminated) onTerminated,
  }) {
    return system.watch(
      watcher: self,
      target: target,
      onTerminated: onTerminated,
    );
  }
}
