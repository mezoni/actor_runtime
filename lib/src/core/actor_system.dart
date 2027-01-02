import 'package:meta/meta.dart';

import '_actor_lifecycle_service.dart';
import '_ask_service.dart';
import '_death_watch_service.dart';
import '_event_dispatcher_service.dart';
import '_time.dart';
import 'actor_context.dart';
import 'actor_event.dart';
import 'actor_ref.dart';
import 'ask.dart';
import 'behavior.dart';
import 'envelope.dart';
import 'logger.dart';
import 'scheduler.dart';
import 'termination.dart';

/// Root runtime container managing actor lifecycles, message scheduling,
/// DeathWatch subscriptions, and causal event tracing.
final class ActorSystem {
  /// Synchronous logger emitting system diagnostic and lifecycle events.
  ///
  /// Subscribe via [Logger.listen] to observe emitted [LogRecord] entries.
  final Logger logger = Logger();

  /// Underlying timer and task execution engine used for all asynchronous
  /// message deliveries and idle watchdogs (defaults to [DefaultScheduler]).
  final Scheduler scheduler;

  late final AskService _askService;

  late final DeathWatchService _deathWatch;

  late final ActorLifecycleService _lifecycle;

  late final EventDispatcherService _dispatcher;

  /// Creates a new isolated [ActorSystem] with the given [scheduler] and
  /// optional [onEvent] causal tracing hook.
  ///
  /// Defaults to [DefaultScheduler] when [scheduler] is omitted.
  ///
  /// When [onEvent] is `null` (the default), causal `<T, M, A, P>` event
  /// tracking (based on Clinger's Actor Event Diagram) and per-message
  /// [ActorEvent] allocations are bypassed on the hot delivery path for maximum
  /// throughput, and `currentEvent` always returns `null`.
  ///
  /// Provide an [onEvent] observer during debugging, testing, or telemetry
  /// collection to receive synchronous arrival events and reconstruct the exact
  /// causal ordering (`activatorId` and `precursorId`) across asynchronous
  /// actor boundaries.
  ActorSystem({
    Scheduler? scheduler,
    void Function(ActorEvent event)? onEvent,
    bool enableCausalTracing = false,
  }) : scheduler = scheduler ?? DefaultScheduler() {
    _deathWatch = DeathWatchService(
      isAlive: (ref) => _lifecycle.isAlive(ref),
      onCallbackError: (error, stackTrace) {
        logger.logInfo(
          'System',
          'DeathWatch callback error: $error\n$stackTrace',
        );
      },
    );

    _askService = AskService(system: this);
    _lifecycle = ActorLifecycleService(
      scheduler: this.scheduler,
      deathWatch: _deathWatch,
      askService: _askService,
      logger: logger,
    );

    _dispatcher = EventDispatcherService(
      scheduler: this.scheduler,
      lifecycle: _lifecycle,
      logger: logger,
      onEvent: onEvent,
      enableCausalTracing: enableCausalTracing,
    );
  }

  /// Total number of currently active actors across the entire system.
  int get activeActorCount {
    return _lifecycle.activeActorCount;
  }

  /// Unmodifiable view of all currently active actor references in the system.
  Iterable<AnyActorRef> get activeActors {
    return _lifecycle.activeActors;
  }

  /// The causal [ActorEvent] currently being processed, or `null` if executing
  /// outside an actor's message-handling turn.
  ActorEvent? get currentEvent {
    return _dispatcher.currentEvent;
  }

  /// Monotonic elapsed duration sourced from this system's [scheduler].
  ///
  /// Use this instead of [DateTime.now] inside actor behaviors and extensions
  /// so time-dependent logic remains deterministic under virtual test clocks.
  Duration get now => scheduler.now;

  /// Sends a [message] message of type [Msg] to [target] and expects a reply
  /// of type [Res], invoking [onDone] upon receiving the response or [onError]
  /// if the request fails.
  ///
  /// Spawns a temporary root responder actor (`ActorRef<Res>`) as an
  /// intermediary to receive the reply without blocking the caller. Reports a
  /// [TimeoutException] to [onError] if [target] does not reply within
  /// [timeout], or a [StateError] if [target] terminates before replying.
  void ask<Msg, Res>(
    ActorRef<Msg> target,
    Ask<Msg, Res> message, {
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    required Duration timeout,
    AnyActorRef? parent,
  }) {
    _askService.ask<Msg, Res>(
      target,
      message,
      timeout: timeout,
      onDone: onDone,
      onError: onError,
      parent: parent,
    );
  }

  /// Returns an unmodifiable view of currently active child actors owned by
  /// [parent] (or an empty set if [parent] has stopped or has no children).
  Set<AnyActorRef> childrenOf(AnyActorRef parent) {
    return _lifecycle.childrenOf(parent);
  }

  /// Whether [ref] is currently registered and active in the runtime.
  bool isAlive(AnyActorRef ref) {
    return _lifecycle.isAlive(ref);
  }

  /// Registers an external [callback] to be invoked when [target] terminates,
  /// returning a disposer function that cancels the subscription.
  ///
  /// If [target] has already terminated, [callback] is invoked immediately
  /// and a no-op disposer is returned.
  ///
  /// **Callback contract:** [callback] runs synchronously during termination
  /// cleanup outside any actor's mailbox turn. Keep it lightweight and
  /// non-throwing.
  void Function() onTerminated(
    AnyActorRef target,
    void Function(AnyActorRef deadTarget, TerminationReason reason) callback,
  ) {
    return _deathWatch.watch(
      target: target,
      callback: callback,
    );
  }

  Timer scheduleLetter<Msg>(
    ActorRef<Msg> target,
    Envelope letter,
    Duration delay,
  ) {
    return _dispatcher.scheduleOnce(target, letter, delay);
  }

  /// Schedules a single [message] to be delivered to [target] after [delay].
  ///
  /// The returned [Timer] is bound to [target]'s lifecycle and is automatically
  /// cancelled if [target] terminates before [delay] elapses. If [target] has
  /// already terminated when called, logs a dead letter and returns an
  /// immediately cancelled [Timer].
  Timer scheduleOnce<Msg>(
    ActorRef<Msg> target,
    Msg message,
    Duration delay,
  ) {
    if (message is Ask) {
      throw ArgumentError.value(
        message,
        'message',
        'Ask messages cannot be sent via scheduleOnce(); use ask() instead.',
      );
    }

    final letter = Envelope(payload: message);
    return _dispatcher.scheduleOnce(target, letter, delay);
  }

  /// Asynchronously sends [message] to [target] after [delay] (defaults to
  /// [Duration.zero]).
  ///
  /// Captures the active [currentEvent] ID as the causal activator unless an
  /// explicit [activatorEventId] is supplied. Guarantees at-most-once delivery
  /// and per-sender FIFO ordering for messages sent with equal delays. If
  /// [target] has already terminated when delivery occurs, the message is
  /// safely dropped and logged as a dead letter without throwing.
  void send<Msg>(
    ActorRef<Msg> target,
    Msg message, {
    Duration delay = Duration.zero,
    int? activatorEventId,
  }) {
    if (message is Ask) {
      throw ArgumentError.value(
        message,
        'message',
        'Ask messages cannot be sent via send(); use ask() instead.',
      );
    }

    final envelope = Envelope(payload: message);
    _dispatcher.send(
      target,
      envelope,
      delay: delay,
      activatorEventId: activatorEventId,
    );
  }

  /// Asynchronously sends each message in [messages] to [target] in iteration
  /// order after [delay] (defaults to [Duration.zero]).
  ///
  /// Preserves the causal activator event ID of the currently executing message
  /// and guarantees that all messages arrive at [target] in exact FIFO order.
  ///
  /// Throws an [ArgumentError] if any element in [messages] is an [Ask]
  /// request; use [ask] for request-reply interactions.
  void sendAll<T>(
    ActorRef<T> target,
    Iterable<T> messages, {
    Duration delay = Duration.zero,
  }) {
    for (final message in messages) {
      send(target, message, delay: delay);
    }
  }

  @internal
  void sendEnvelope<Msg>(
    ActorRef<Msg> target,
    Envelope envelope, {
    Duration delay = Duration.zero,
    int? activatorEventId,
  }) {
    _dispatcher.send(
      target,
      envelope,
      delay: delay,
      activatorEventId: activatorEventId,
    );
  }

  /// Spawns an independent root-level actor named [name], using [factory] to
  /// create its initial [Behavior].
  ///
  /// Root actors have no parent and remain active until they stop themselves
  /// (by returning [Behavior.stopped]), crash with an unhandled exception, are
  /// stopped via [stop] or [terminateAll], or exceed [idleTimeout] without
  /// receiving any messages.
  ActorRef<Msg> spawn<Msg>(
    String name,
    BehaviorFactory<Msg> factory, {
    Duration? idleTimeout,
  }) {
    return _lifecycle.spawn(
      name: name,
      createContext: (ref) => ActorContext<Msg>(
        self: ref,
        system: this,
        envelope: Envelope(payload: null),
      ),
      factory: factory,
      idleTimeout: idleTimeout,
    );
  }

  /// Spawns a child actor named [name] owned by [parent], using [factory] to
  /// create its initial [Behavior].
  ///
  /// The child shares the lifecycle of [parent] and is automatically terminated
  /// (bottom-up, firing `onExit` and `onStop`) whenever [parent] stops or
  /// crashes. If [idleTimeout] is provided, the child terminates automatically
  /// if it receives no messages for that duration.
  ///
  /// Throws a [StateError] if [parent] has already terminated.
  ActorRef<Msg> spawnChild<Msg>({
    required AnyActorRef parent,
    required String name,
    required BehaviorFactory<Msg> factory,
    Duration? idleTimeout,
  }) {
    return _lifecycle.spawnChild(
      parent: parent,
      name: name,
      createContext: (ref) => ActorContext<Msg>(
        self: ref,
        system: this,
        envelope: Envelope(payload: null),
      ),
      factory: factory,
      creationEventId: _dispatcher.currentEvent?.id,
      nextSpawnIndex: _dispatcher.nextSpawnIndex,
      idleTimeout: idleTimeout,
    );
  }

  /// Forcefully stops [target] and all of its active child actors (bottom-up),
  /// firing their `onExit` and `onStop` cleanup hooks with
  /// [StopCause.manual].
  ///
  /// Has no effect if [target] has already terminated.
  void stop(AnyActorRef target) {
    _lifecycle.terminate(target, const ForcefullyStopped(StopCause.manual));
  }

  /// Forcefully terminates all active root actors and their entire subtrees
  /// (bottom-up), firing all `onExit` and `onStop` cleanup hooks.
  void terminateAll() {
    _lifecycle.terminateAll();
  }

  /// Monitors [target] and delivers the message produced by [onTerminated]
  /// to [watcher]'s mailbox when [target] stops or crashes, returning a
  /// disposer function that cancels the subscription.
  ///
  /// Throws an [ArgumentError] if [watcher] and [target] refer to the same
  /// actor.
  ///
  /// **Mapper contract:** [onTerminated] executes synchronously outside
  /// [watcher]'s message-processing turn when [target] terminates. Keep it a
  /// pure, side-effect-free transformation into [WatcherMsg]—do not mutate
  /// actor state or throw exceptions inside [onTerminated]. Perform all
  /// reactions (including rethrowing/escalating errors) inside the actor's
  /// [Behavior] upon receiving the mapped message.
  void Function() watch<WatcherMsg, TargetMsg>({
    required ActorRef<WatcherMsg> watcher,
    required ActorRef<TargetMsg> target,
    required WatcherMsg Function(ActorTerminated<TargetMsg> terminated)
        onTerminated,
  }) {
    return _deathWatch.watch(
      target: target,
      watcher: watcher,
      callback: (dead, reason) => send(
        watcher,
        onTerminated(ActorTerminated<TargetMsg>(target, reason)),
      ),
    );
  }
}
