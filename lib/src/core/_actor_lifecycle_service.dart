import 'package:meta/meta.dart';

import '_actor_cell.dart';
import '_ask_service.dart';
import '_death_watch_service.dart';
import 'actor_context.dart';
import 'actor_ref.dart';
import 'behavior.dart';
import 'logger.dart';
import 'scheduler.dart';
import 'termination.dart';

/// Internal service managing active actor cells, parent-child ownership
/// hierarchies, idle watchdogs, and bottom-up cascade termination.
@internal
final class ActorLifecycleService {
  final Scheduler _scheduler;
  final DeathWatchService _deathWatch;
  final AskService _askService;
  final Logger _logger;
  final Map<AnyActorRef, ActorCell> _cells = {};
  int _rootSpawnCounter = 0;

  /// Creates an [ActorLifecycleService] backed by [scheduler] and [deathWatch].
  ActorLifecycleService({
    required Scheduler scheduler,
    required DeathWatchService deathWatch,
    required AskService askService,
    required Logger logger,
  })  : _scheduler = scheduler,
        _deathWatch = deathWatch,
        _askService = askService,
        _logger = logger;

  /// Total number of currently active actors tracked by the runtime.
  int get activeActorCount {
    return _cells.length;
  }

  /// Unmodifiable snapshot of all currently active actor references.
  Iterable<AnyActorRef> get activeActors {
    return List.unmodifiable(_cells.keys);
  }

  /// Arms or resets the inactivity watchdog for [ref] if an idle timeout is
  /// configured on [cell], terminating [ref] with [StopCause.idleTimeout] upon
  /// expiration.
  void armIdleWatchdog(AnyActorRef ref, ActorCell cell) {
    cell.resetIdleTimer((timeout) {
      if (isAlive(ref)) {
        terminate(ref, const ForcefullyStopped(StopCause.idleTimeout));
      }
    });
  }

  /// Returns the active [ActorCell] for [ref], or `null` if [ref] has stopped.
  ActorCell? cellOf(AnyActorRef ref) {
    return _cells[ref];
  }

  /// Returns an unmodifiable view of active child actors owned by [parent],
  /// or an empty set if [parent] has stopped or has no children.
  Set<AnyActorRef> childrenOf(AnyActorRef parent) {
    return cellOf(parent)?.children ?? const {};
  }

  /// Whether [ref] is currently registered and active in the runtime.
  bool isAlive(AnyActorRef ref) {
    return _cells.containsKey(ref);
  }

  /// Spawns a new root-level actor named [name] with no parent.
  ActorRef<Msg> spawn<Msg>({
    required String name,
    required ActorContext<Msg> Function(ActorRef<Msg> ref) createContext,
    required BehaviorFactory<Msg> factory,
    Duration? idleTimeout,
  }) {
    return _spawnInternal(
      parent: null,
      name: name,
      creationEventId: null,
      nextSpawnIndex: () => _rootSpawnCounter++,
      createContext: createContext,
      factory: factory,
      idleTimeout: idleTimeout,
    );
  }

  /// Spawns a new child actor named [name] owned by [parent], assigning causal
  /// Clinger coordinates from [creationEventId] and [nextSpawnIndex].
  ///
  /// Throws a [StateError] if [parent] has already terminated.
  ActorRef<Msg> spawnChild<Msg>({
    required AnyActorRef parent,
    required String name,
    required ActorContext<Msg> Function(ActorRef<Msg> ref) createContext,
    required BehaviorFactory<Msg> factory,
    required int? creationEventId,
    required int Function() nextSpawnIndex,
    Duration? idleTimeout,
  }) {
    return _spawnInternal(
      parent: parent,
      name: name,
      creationEventId: creationEventId,
      nextSpawnIndex:
          creationEventId != null ? nextSpawnIndex : () => _rootSpawnCounter++,
      createContext: createContext,
      factory: factory,
      idleTimeout: idleTimeout,
    );
  }

  /// Terminates [target] with [reason], recursively stopping all of its active
  /// children bottom-up before disposing [target] and notifying DeathWatch.
  ///
  /// Has no effect if [target] has already terminated or is currently
  /// terminating.
  void terminate(AnyActorRef target, TerminationReason reason) {
    final cell = _detachCell(target);
    if (cell == null) {
      return;
    }

    final childrenSnapshot = cell.childrenSnapshot;
    for (var i = 0; i < childrenSnapshot.length; i++) {
      final child = childrenSnapshot[i];
      terminate(child, const ForcefullyStopped(StopCause.parentStopped));
    }

    _logger.logInfo(
      'System',
      'Actor $target terminated ($reason).',
      tag: 'Termination',
    );

    try {
      cell.dispose();
    } on Object catch (error, stackTrace) {
      _logger.logError(
        'System',
        'Error in onStop for $target',
        tag: 'Termination',
        error: error,
        stackTrace: stackTrace,
      );
    } finally {
      _deathWatch.notifyTerminated(target, reason);
    }
  }

  /// Forcefully stops all active root actors and their entire subtrees
  /// bottom-up with [StopCause.manual].
  void terminateAll() {
    if (_cells.isEmpty) {
      return;
    }

    final roots = <AnyActorRef>[];
    for (final cell in _cells.values) {
      if (cell.isRoot) {
        roots.add(cell.self);
      }
    }

    for (var i = 0; i < roots.length; i++) {
      terminate(roots[i], const ForcefullyStopped(StopCause.manual));
    }
  }

  /// Atomically removes [target] from the active actor registry and unlinks it
  /// from its [ActorCell.parent], returning the detached [ActorCell] or `null`
  /// if [target] was not registered.
  ActorCell? _detachCell(AnyActorRef target) {
    final cell = _cells.remove(target);
    if (cell == null) {
      return null;
    }

    final parent = cell.parent;
    if (parent != null) {
      cellOf(parent)?.removeChild(target);
    }

    return cell;
  }

  /// Atomically registers [cell] in the active actor registry and links it
  /// to its [ActorCell.parent], if present.
  void _registerCell(ActorCell cell) {
    final ref = cell.self;
    _cells[ref] = cell;
    final parent = cell.parent;
    if (parent != null) {
      cellOf(parent)?.addChild(ref);
    }
  }

  ActorRef<Msg> _spawnInternal<Msg>({
    required AnyActorRef? parent,
    required String name,
    required int? creationEventId,
    required int Function() nextSpawnIndex,
    required ActorContext<Msg> Function(ActorRef<Msg> ref) createContext,
    required BehaviorFactory<Msg> factory,
    Duration? idleTimeout,
  }) {
    if (parent != null && !isAlive(parent)) {
      throw StateError(
        'Cannot spawn child "$name": parent $parent is already stopped.',
      );
    }

    final ref = ActorRef<Msg>(
      name,
      creationEventId: creationEventId,
      spawnIndex: nextSpawnIndex(),
    );

    final ctx = createContext(ref);
    final cell = ActorCell(
      self: ref,
      context: ctx,
      scheduler: _scheduler,
      behavior: Behavior.stopped(),
      askService: _askService,
      lifecycleService: this,
      logger: _logger,
      parent: parent,
      lastEventId: creationEventId,
      idleTimeout: idleTimeout,
    );

    _registerCell(cell);
    try {
      cell.behavior = factory(ctx);
    } on Object catch (error, stackTrace) {
      terminate(ref, Crashed(error, stackTrace));
      rethrow;
    }

    if (!isAlive(ref)) {
      return ref;
    }

    if (cell.behavior.isStopped) {
      terminate(ref, const StoppedGracefully());
      return ref;
    }

    armIdleWatchdog(ref, cell);
    return ref;
  }
}
