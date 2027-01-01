import 'dart:math';

import '../actors.dart';

/// Creates a group router [Behavior] that distributes incoming messages of type
/// [Msg] across a set of pre-existing external [routees].
///
/// Unlike a pool router, a group router does not own or respawn its routees:
/// - **Deduplication & monitoring:** Deduplicates [routees] and monitors each
///   active routee via `DeathWatch`, automatically pruning terminated actors
///   from the routing table without respawning them.
/// - **Routing strategy:** Selects target routees using [strategy] (defaults
///   to [RoundRobinRouting] if omitted).
/// - **Empty-group handling:** Applies [emptyPolicy] whenever no live routees
///   remain (either immediately upon creation or after the last routee stops),
///   stopping the router under `EmptyPoolPolicy.stopRouter` or silently
///   dropping messages under `EmptyPoolPolicy.dropMessages`.
Behavior<Object?> createGroupRouterBehavior<Msg>(
  ActorContext<Object?> ctx, {
  required List<ActorRef<Msg>> routees,
  RoutingStrategy<Msg>? strategy,
  EmptyPoolPolicy emptyPolicy = EmptyPoolPolicy.stopRouter,
}) {
  final machine = _GroupRouterMachine<Msg>(
    ctx,
    routees: routees,
    strategy: strategy ?? RoundRobinRouting<Msg>(),
    emptyPolicy: emptyPolicy,
  );

  if (machine.shouldStopImmediately) {
    return Behavior.stopped();
  }

  machine.watchAll();
  return Behavior<Object?>((msg) {
    if (msg is ActorTerminated<Msg>) {
      final shouldStop = machine.onRouteeTerminated(msg.ref);
      return shouldStop ? Behavior.stopped() : Behavior.same();
    }

    machine.route(msg as Msg);
    return Behavior.same();
  });
}

/// Creates a pool router [Behavior] that spawns, owns, and monitors a fixed-size
/// pool of [poolSize] child worker actors created by [workerFactory].
///
/// Coordinates worker lifecycle and message distribution inside [ctx]:
/// - **Worker spawning & naming:** Spawns [poolSize] child actors indexed from
///   `0` to `poolSize - 1`, naming each worker via [childNameBuilder] (or a
///   default index-suffixed name).
/// - **Routing strategy:** Distributes incoming messages of type [Msg] across
///   live workers using [strategy] (defaults to [RoundRobinRouting] if
///   omitted).
/// - **Crash recovery & pruning:** Watches all workers via `DeathWatch`. When a
///   worker terminates with an unhandled error (`Crashed`) and
///   [restartCrashedWorkers] is `true`, spawns a replacement worker at the same
///   slot; when a worker stops gracefully (or when [restartCrashedWorkers] is
///   `false`), removes it from the active pool.
/// - **Empty-pool handling:** Applies [emptyPolicy] if no live workers remain,
///   stopping the router under `EmptyPoolPolicy.stopRouter` or silently
///   dropping messages under `EmptyPoolPolicy.dropMessages`.
///
/// Throws an [ArgumentError] if [poolSize] is less than `1`.
Behavior<Object?> createPoolRouterBehavior<Msg>(
  ActorContext<Object?> ctx, {
  required int poolSize,
  required Behavior<Msg> Function(ActorContext<Msg> ctx, int index)
      workerFactory,
  RoutingStrategy<Msg>? strategy,
  bool restartCrashedWorkers = true,
  EmptyPoolPolicy emptyPolicy = EmptyPoolPolicy.stopRouter,
  ChildNameBuilder? childNameBuilder,
}) {
  if (poolSize <= 0) {
    throw ArgumentError.value(
      poolSize,
      'poolSize',
      'Must be greater than zero.',
    );
  }

  final machine = _PoolRouterMachine<Msg>(
    ctx,
    poolSize: poolSize,
    workerFactory: workerFactory,
    strategy: strategy ?? RoundRobinRouting<Msg>(),
    restartCrashedWorkers: restartCrashedWorkers,
    emptyPolicy: emptyPolicy,
    childNameBuilder: childNameBuilder ?? defaultChildName,
  );

  machine.initialize();
  return Behavior<Object?>((msg) {
    if (msg is _SlotTerminated<Msg>) {
      final shouldStop = machine.onSlotTerminated(msg);
      return shouldStop ? Behavior.stopped() : Behavior.same();
    }

    machine.route(msg as Msg);
    return Behavior.same();
  });
}

/// Routing strategy that delivers every incoming message to all currently
/// active routees in the pool or group.
///
/// Useful for fan-out notifications, cache invalidation broadcasts, or
/// pub-sub-style worker coordination where every live routee must process each
/// message independently. If no active routees are available, delivery is
/// deferred to the router's configured [EmptyPoolPolicy].
final class BroadcastRouting<Msg> implements RoutingStrategy<Msg> {
  /// Creates a [BroadcastRouting] strategy instance.
  const BroadcastRouting();

  @override
  List<ActorRef<Msg>> select(List<ActorRef<Msg>> routees, Msg message) {
    if (routees.isEmpty) {
      return const [];
    }

    return routees;
  }
}

/// Routing strategy that consistently maps incoming messages with the same
/// extracted key to the same active routee.
///
/// Uses [keyExtractor] to derive a routing key from each message and hashes
/// that key across the list of currently active routees, preserving per-entity
/// ordering and locality (such as routing all commands for a given `orderId`
/// or `userId` to the same worker) as long as the active routee set remains
/// unchanged.
final class ConsistentHashRouting<Msg> implements RoutingStrategy<Msg> {
  /// Callback extracting a deterministic routing key (such as an entity ID or
  /// tenant identifier) from an incoming message of type [Msg].
  final Object? Function(Msg message) keyExtractor;

  /// Creates a [ConsistentHashRouting] strategy that selects target routees
  /// based on the hash of the key returned by [keyExtractor].
  ConsistentHashRouting(this.keyExtractor);

  @override
  List<ActorRef<Msg>> select(List<ActorRef<Msg>> routees, Msg message) {
    if (routees.isEmpty) {
      return const [];
    }

    final key = keyExtractor(message);
    final hash = key.hashCode & 0x7fffffff;
    return [routees[hash % routees.length]];
  }
}

/// Policy determining how a pool or group router behaves when no active
/// routees remain in its routing table.
enum EmptyPoolPolicy {
  /// Automatically stops the router actor itself as soon as no live routees
  /// remain (either on startup if all initial routees are dead, or after the
  /// last active routee terminates).
  stopRouter,

  /// Keeps the router actor alive even when empty, logging and discarding
  /// subsequent incoming messages until the router is manually stopped.
  dropMessages,
}

/// Routing strategy that selects a single active routee uniformly at random
/// for each incoming message.
///
/// Optionally accepts a custom [Random] generator (useful for seeded
/// deterministic testing), defaulting to a standard unseeded [Random]
/// instance.
final class RandomRouting<Msg> implements RoutingStrategy<Msg> {
  final Random _random;

  /// Creates a [RandomRouting] strategy using an optional [random] number
  /// generator.
  RandomRouting([Random? random]) : _random = random ?? Random();

  @override
  List<ActorRef<Msg>> select(List<ActorRef<Msg>> routees, Msg message) {
    if (routees.isEmpty) {
      return const [];
    }

    return [routees[_random.nextInt(routees.length)]];
  }
}

/// Routing strategy that distributes incoming messages sequentially across
/// active routees in circular order (`0, 1, ..., N - 1, 0, ...`).
///
/// Balances load evenly across all live workers or group members when
/// processing costs per message are roughly uniform.
final class RoundRobinRouting<Msg> implements RoutingStrategy<Msg> {
  int _index = 0;

  @override
  List<ActorRef<Msg>> select(List<ActorRef<Msg>> routees, Msg message) {
    if (routees.isEmpty) {
      return const [];
    }

    final selected = routees[_index % routees.length];
    _index = (_index + 1) % routees.length;
    return [selected];
  }
}

/// Strategy contract determining which active routees receive an incoming
/// message of type [Msg] in a pool or group router.
///
/// Built-in implementations include [RoundRobinRouting], [RandomRouting],
/// [BroadcastRouting], and [ConsistentHashRouting]. Custom strategies can
/// implement [select] to customize load balancing, sharding, or multicast
/// fan-out.
abstract interface class RoutingStrategy<Msg> {
  /// Selects zero, one, or multiple target actors from the non-empty list of
  /// currently active [routees] to receive [message].
  ///
  /// Returning an empty list causes the router to drop [message] for that
  /// turn without stopping the router.
  List<ActorRef<Msg>> select(List<ActorRef<Msg>> routees, Msg message);
}

final class _GroupRouterMachine<Msg> {
  final ActorContext<Object?> ctx;
  final RoutingStrategy<Msg> strategy;
  final EmptyPoolPolicy emptyPolicy;
  final List<ActorRef<Msg>> _active;

  _GroupRouterMachine(
    this.ctx, {
    required List<ActorRef<Msg>> routees,
    required this.strategy,
    required this.emptyPolicy,
  }) : _active = routees.toSet().toList(growable: true);

  bool get shouldStopImmediately {
    return _active.isEmpty && emptyPolicy == EmptyPoolPolicy.stopRouter;
  }

  bool onRouteeTerminated(ActorRef<Msg> terminated) {
    _active.removeWhere((r) => r == terminated);
    return _active.isEmpty && emptyPolicy == EmptyPoolPolicy.stopRouter;
  }

  void route(Msg message) {
    if (_active.isEmpty) {
      ctx.logger.logInfo(
        'Router',
        '${message.runtimeType} for ${ctx.self} dropped (reason: group is empty).',
        tag: 'DeadLetter',
      );

      return;
    }

    final targets = strategy.select(List.unmodifiable(_active), message);
    for (var i = 0; i < targets.length; i++) {
      final target = targets[i];
      ctx.send(target, message);
    }
  }

  void watchAll() {
    for (final routee in _active) {
      ctx.watch<Msg>(
        target: routee,
        onTerminated: (signal) => signal,
      );
    }
  }
}

final class _PoolRouterMachine<Msg> {
  final ActorContext<Object?> ctx;
  final int poolSize;
  final Behavior<Msg> Function(ActorContext<Msg> ctx, int index) workerFactory;
  final RoutingStrategy<Msg> strategy;
  final bool restartCrashedWorkers;
  final EmptyPoolPolicy emptyPolicy;
  final ChildNameBuilder childNameBuilder;
  final List<ActorRef<Msg>?> _slots;
  final List<int> _generations;
  List<ActorRef<Msg>> _activeWorkers = const [];

  _PoolRouterMachine(
    this.ctx, {
    required this.poolSize,
    required this.workerFactory,
    required this.strategy,
    required this.restartCrashedWorkers,
    required this.emptyPolicy,
    required this.childNameBuilder,
  })  : _slots = List<ActorRef<Msg>?>.filled(poolSize, null),
        _generations = List<int>.filled(poolSize, 0);

  void initialize() {
    for (var i = 0; i < poolSize; i++) {
      _spawnSlot(i);
    }
  }

  bool onSlotTerminated(_SlotTerminated<Msg> event) {
    if (_slots[event.slotIndex] != event.signal.ref) {
      return false;
    }

    switch (event.signal.reason) {
      case Crashed() when restartCrashedWorkers:
        _spawnSlot(event.slotIndex);
        return false;

      case Crashed():
      case StoppedGracefully():
      case ForcefullyStopped():
        _slots[event.slotIndex] = null;
        _syncActiveWorkers();
        return _activeWorkers.isEmpty &&
            emptyPolicy == EmptyPoolPolicy.stopRouter;
    }
  }

  void route(Msg message) {
    if (_activeWorkers.isEmpty) {
      ctx.logger.logInfo(
        'Router',
        '${ctx.self} dropped ${message.runtimeType} (reason: no active workers).',
        tag: 'EmptyPool',
      );

      return;
    }

    final targets = strategy.select(_activeWorkers, message);
    for (var i = 0; i < targets.length; i++) {
      final target = targets[i];
      ctx.send(target, message);
    }
  }

  void _spawnSlot(int index) {
    final gen = ++_generations[index];
    final worker = ctx.spawn<Msg>(
      childNameBuilder('worker-$index', gen),
      (wCtx) => workerFactory(wCtx, index),
    );
    _slots[index] = worker;
    _syncActiveWorkers();
    ctx.watch<Msg>(
      target: worker,
      onTerminated: (signal) => _SlotTerminated<Msg>(index, signal),
    );
  }

  void _syncActiveWorkers() {
    _activeWorkers = List<ActorRef<Msg>>.unmodifiable(
      _slots.whereType<ActorRef<Msg>>(),
    );
  }
}

final class _SlotTerminated<Msg> {
  final int slotIndex;
  final ActorTerminated<Msg> signal;

  _SlotTerminated(this.slotIndex, this.signal);
}

/// Convenience extension on [ActorContext] for spawning supervised child pool
/// and group routers from inside a parent actor's [Behavior].
extension ActorRouterContextExtension<ParentMsg> on ActorContext<ParentMsg> {
  /// Spawns a child group router named [name] owned by this actor (`self`)
  /// that distributes messages of type [Msg] across pre-existing [routees].
  ///
  /// The router deduplicates [routees], monitors them via `DeathWatch`, and
  /// prunes terminated actors without respawning them:
  /// - [strategy]: Routing algorithm selecting target routees (defaults to
  ///   [RoundRobinRouting]).
  /// - [emptyPolicy]: Behavior applied when no live routees remain (defaults
  ///   to `EmptyPoolPolicy.stopRouter`).
  ///
  /// Returns a typed [ActorRef] for messages of type [Msg] addressing the group
  /// router.
  ActorRef<Msg> spawnGroup<Msg>(
    String name, {
    required List<ActorRef<Msg>> routees,
    RoutingStrategy<Msg>? strategy,
    EmptyPoolPolicy emptyPolicy = EmptyPoolPolicy.stopRouter,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) {
        return createGroupRouterBehavior<Msg>(
          ctx,
          routees: routees,
          strategy: strategy,
          emptyPolicy: emptyPolicy,
        );
      },
    );

    return ActorRef.castFrom(ref);
  }

  /// Spawns a child pool router named [name] owned by this actor (`self`)
  /// that creates and manages [poolSize] child worker actors using
  /// [workerFactory].
  ///
  /// The router distributes incoming messages of type [Msg] across its live
  /// workers and watches them via `DeathWatch`:
  /// - [poolSize]: Number of worker actors to spawn (indexed `0` through
  ///   `poolSize - 1`).
  /// - [workerFactory]: Factory callback creating the [Behavior] for each
  ///   worker slot.
  /// - [strategy]: Routing algorithm selecting target workers (defaults to
  ///   [RoundRobinRouting]).
  /// - [restartCrashedWorkers]: When `true` (default), automatically respawns
  ///   workers that terminate due to an unhandled exception (`Crashed`); when
  ///   `false`, removes crashed workers from the pool.
  /// - [emptyPolicy]: Behavior applied when no live workers remain (defaults
  ///   to `EmptyPoolPolicy.stopRouter`).
  /// - [childNameBuilder]: Optional callback customizing the name assigned to
  ///   each worker slot and restarted incarnation.
  ///
  /// Throws an [ArgumentError] if [poolSize] is less than `1`.
  ///
  /// Returns a typed [ActorRef] for messages of type [Msg] addressing the pool
  /// router.
  ActorRef<Msg> spawnPool<Msg>(
    String name, {
    required int poolSize,
    required Behavior<Msg> Function(ActorContext<Msg> ctx, int index)
        workerFactory,
    RoutingStrategy<Msg>? strategy,
    bool restartCrashedWorkers = true,
    EmptyPoolPolicy emptyPolicy = EmptyPoolPolicy.stopRouter,
    ChildNameBuilder? childNameBuilder,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) {
        return createPoolRouterBehavior<Msg>(
          ctx,
          poolSize: poolSize,
          workerFactory: workerFactory,
          strategy: strategy,
          restartCrashedWorkers: restartCrashedWorkers,
          emptyPolicy: emptyPolicy,
          childNameBuilder: childNameBuilder,
        );
      },
    );

    return ActorRef<Msg>.castFrom(ref);
  }
}

/// Convenience extension on [ActorSystem] for spawning root-level pool and
/// group routers at the top level of the actor hierarchy.
extension ActorRouterSystemExtension on ActorSystem {
  /// Spawns a root-level group router named [name] on this [ActorSystem] that
  /// distributes messages of type [Msg] across pre-existing [routees].
  ///
  /// The router deduplicates [routees], monitors them via `DeathWatch`, and
  /// prunes terminated actors without respawning them:
  /// - [name]: A unique name identifying the router actor within this
  ///   [ActorSystem].
  /// - [routees]: Target actors that will receive routed messages.
  /// - [strategy]: Routing algorithm selecting target routees (defaults to
  ///   [RoundRobinRouting]).
  /// - [emptyPolicy]: Behavior applied when no live routees remain (defaults
  ///   to `EmptyPoolPolicy.stopRouter`).
  ///
  /// Returns a typed [ActorRef] for messages of type [Msg] addressing the group
  /// router.
  ActorRef<Msg> spawnGroup<Msg>(
    String name, {
    required List<ActorRef<Msg>> routees,
    RoutingStrategy<Msg>? strategy,
    EmptyPoolPolicy emptyPolicy = EmptyPoolPolicy.stopRouter,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) {
        return createGroupRouterBehavior<Msg>(
          ctx,
          routees: routees,
          strategy: strategy,
          emptyPolicy: emptyPolicy,
        );
      },
    );

    return ActorRef<Msg>.castFrom(ref);
  }

  /// Spawns a root-level pool router named [name] on this [ActorSystem] that
  /// creates and manages [poolSize] child worker actors using [workerFactory].
  ///
  /// The router distributes incoming messages of type [Msg] across its live
  /// workers and watches them via `DeathWatch`:
  /// - [name]: A unique name identifying the root router actor within this
  ///   [ActorSystem].
  /// - [poolSize]: Number of worker actors to spawn (indexed `0` through
  ///   `poolSize - 1`).
  /// - [workerFactory]: Factory callback creating the [Behavior] for each
  ///   worker slot.
  /// - [strategy]: Routing algorithm selecting target workers (defaults to
  ///   [RoundRobinRouting]).
  /// - [restartCrashedWorkers]: When `true` (default), automatically respawns
  ///   workers that terminate due to an unhandled exception (`Crashed`); when
  ///   `false`, removes crashed workers from the pool.
  /// - [emptyPolicy]: Behavior applied when no live workers remain (defaults
  ///   to `EmptyPoolPolicy.stopRouter`).
  /// - [childNameBuilder]: Optional callback customizing the name assigned to
  ///   each worker slot and restarted incarnation.
  ///
  /// Throws an [ArgumentError] if [poolSize] is less than `1`.
  ///
  /// Returns a typed [ActorRef] for messages of type [Msg] addressing the pool
  /// router.
  ActorRef<Msg> spawnPool<Msg>(
    String name, {
    required int poolSize,
    required Behavior<Msg> Function(ActorContext<Msg> ctx, int index)
        workerFactory,
    RoutingStrategy<Msg>? strategy,
    bool restartCrashedWorkers = true,
    EmptyPoolPolicy emptyPolicy = EmptyPoolPolicy.stopRouter,
    ChildNameBuilder? childNameBuilder,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) {
        return createPoolRouterBehavior<Msg>(
          ctx,
          poolSize: poolSize,
          workerFactory: workerFactory,
          strategy: strategy,
          restartCrashedWorkers: restartCrashedWorkers,
          emptyPolicy: emptyPolicy,
          childNameBuilder: childNameBuilder,
        );
      },
    );

    return ActorRef<Msg>.castFrom(ref);
  }
}
