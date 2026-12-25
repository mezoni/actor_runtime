import 'dart:math';

import '../actors.dart';

/// Creates a group router [Behavior] forwarding messages across pre-existing [routees].
Behavior<Object?> createGroupRouter<Msg>(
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

/// Creates a pool router [Behavior] that spawns and monitors [poolSize] child workers.
Behavior<Object?> createPoolRouter<Msg>(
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

/// Delivers every incoming message to all currently active routees.
final class BroadcastRouting<Msg> implements RoutingStrategy<Msg> {
  const BroadcastRouting();

  @override
  List<ActorRef<Msg>> select(List<ActorRef<Msg>> routees, Msg message) {
    if (routees.isEmpty) {
      return const [];
    }

    return routees;
  }
}

/// Routes messages with the same extracted key to the same active routee.
final class ConsistentHashRouting<Msg> implements RoutingStrategy<Msg> {
  final Object? Function(Msg message) keyExtractor;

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

/// Policy determining how a router behaves when no active workers remain.
enum EmptyPoolPolicy {
  /// Terminates the router actor itself when the last worker stops.
  stopRouter,

  /// Keeps the router alive and logs/drops incoming messages until stopped.
  dropMessages,
}

/// Selects a single active routee uniformly at random for each message.
final class RandomRouting<Msg> implements RoutingStrategy<Msg> {
  final Random _random;

  RandomRouting([Random? random]) : _random = random ?? Random();

  @override
  List<ActorRef<Msg>> select(List<ActorRef<Msg>> routees, Msg message) {
    if (routees.isEmpty) {
      return const [];
    }

    return [routees[_random.nextInt(routees.length)]];
  }
}

/// Distributes messages sequentially across active routees in circular order.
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

/// Strategy interface determining which worker(s) receive an incoming [message].
abstract interface class RoutingStrategy<Msg> {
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
      ctx.system.log(
        '[Router] ${ctx.self} dropped ${message.runtimeType} (reason: group is empty).',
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
      ctx.system.log(
        '[Router] ${ctx.self} dropped ${message.runtimeType} (reason: no active workers).',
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

extension ActorRouterContextExtension<ParentMsg> on ActorContext<ParentMsg> {
  ActorRef<Msg> spawnGroup<Msg>(
    String name, {
    required List<ActorRef<Msg>> routees,
    RoutingStrategy<Msg>? strategy,
    EmptyPoolPolicy emptyPolicy = EmptyPoolPolicy.stopRouter,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) {
        return createGroupRouter<Msg>(
          ctx,
          routees: routees,
          strategy: strategy,
          emptyPolicy: emptyPolicy,
        );
      },
    );

    return ActorRef.castFrom(ref);
  }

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
        return createPoolRouter<Msg>(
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

extension ActorRouterSystemExtension on ActorSystem {
  ActorRef<Msg> spawnGroup<Msg>(
    String name, {
    required List<ActorRef<Msg>> routees,
    RoutingStrategy<Msg>? strategy,
    EmptyPoolPolicy emptyPolicy = EmptyPoolPolicy.stopRouter,
  }) {
    final ref = spawn<Object?>(
      name,
      (ctx) {
        return createGroupRouter<Msg>(
          ctx,
          routees: routees,
          strategy: strategy,
          emptyPolicy: emptyPolicy,
        );
      },
    );

    return ActorRef<Msg>.castFrom(ref);
  }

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
        return createPoolRouter<Msg>(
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
