import '../actors.dart';

/// Creates a typed Pub-Sub [Behavior<EventBusMsg>] that routes published domain
/// events to matching subscribers and automatically purges terminated
/// subscribers via `DeathWatch`.
///
/// Coordinates subscriptions and message delivery inside [ctx]:
/// - **Exact & polymorphic matching:** Routes events by exact runtime type
///   by default, or across subtype hierarchies (`event is Event`) when a
///   subscriber registers with `matchSubtypes: true`.
/// - **Optional topic filtering:** Supports named string topics so
///   subscribers can scope delivery to specific channels or subjects.
/// - **Re-entrant safety & lifecycle cleanup:** Snapshots matching
///   subscriptions before dispatch so subscribers can safely subscribe or
///   unsubscribe mid-delivery, and watches every subscriber via `DeathWatch`
///   to remove dead references automatically when they stop.
Behavior<EventBusMsg> createEventBusBehavior(
  ActorContext<EventBusMsg> ctx,
) {
  final typeSubscriptions = <SubscribeType<dynamic>>[];
  final topicSubscriptions = <String, List<SubscribeTopic<dynamic>>>{};
  final unwatchBySubscriber = <AnyActorRef, void Function()>{};

  bool hasSubscriptions(AnyActorRef subscriber) {
    if (typeSubscriptions.any((s) => s.subscriber == subscriber)) {
      return true;
    }

    return topicSubscriptions.values.any(
      (list) => list.any((s) => s.subscriber == subscriber),
    );
  }

  void syncWatch(AnyActorRef subscriber) {
    final active = hasSubscriptions(subscriber);
    final isWatched = unwatchBySubscriber.containsKey(subscriber);
    if (active && !isWatched) {
      unwatchBySubscriber[subscriber] = ctx.watch<Object?>(
        target: subscriber,
        onTerminated: (signal) => _SubscriberTerminated(signal.ref),
      );
    } else if (!active && isWatched) {
      unwatchBySubscriber.remove(subscriber)?.call();
    }
  }

  void addTypeSubscription(SubscribeType<dynamic> sub) {
    typeSubscriptions.removeWhere(
      (s) => s.subscriber == sub.subscriber && s.runtimeType == sub.runtimeType,
    );

    typeSubscriptions.add(sub);
    syncWatch(sub.subscriber);
  }

  void addTopicSubscription(SubscribeTopic<dynamic> sub) {
    final list = topicSubscriptions[sub.topic] ??= [];
    list.removeWhere((s) => s.subscriber == sub.subscriber);
    list.add(sub);
    syncWatch(sub.subscriber);
  }

  void removeFromTopic(AnyActorRef subscriber, String topic) {
    final list = topicSubscriptions[topic];
    if (list == null) {
      return;
    }

    list.removeWhere((s) => s.subscriber == subscriber);
    if (list.isEmpty) {
      topicSubscriptions.remove(topic);
    }
  }

  void removeSubscriber(AnyActorRef subscriber, {String? topic}) {
    if (topic != null) {
      removeFromTopic(subscriber, topic);
    } else {
      typeSubscriptions.removeWhere((s) => s.subscriber == subscriber);
      final keys = topicSubscriptions.keys.toList();
      for (var i = 0; i < keys.length; i++) {
        final key = keys[i];
        removeFromTopic(subscriber, key);
      }
    }

    syncWatch(subscriber);
  }

  void handleTerminated(AnyActorRef deadSubscriber) {
    unwatchBySubscriber.remove(deadSubscriber);
    removeSubscriber(deadSubscriber);
  }

  void publishToTypes(Object event) {
    for (final sub in typeSubscriptions.toList()) {
      if (sub.matches(event)) {
        sub.deliver(ctx, event);
      }
    }
  }

  void publishToTopic(Object event, String? topic) {
    if (topic == null) {
      return;
    }

    final list = topicSubscriptions[topic];
    if (list == null) {
      return;
    }

    for (final sub in list.toList()) {
      if (sub.matches(event)) {
        sub.deliver(ctx, event);
      }
    }
  }

  return Behavior<EventBusMsg>((msg) {
    switch (msg) {
      case SubscribeType():
        addTypeSubscription(msg);
        return Behavior.same();

      case SubscribeTopic():
        addTopicSubscription(msg);
        return Behavior.same();

      case UnsubscribeBus(:final subscriber, :final topic):
        removeSubscriber(subscriber, topic: topic);
        return Behavior.same();

      case _SubscriberTerminated(:final deadSubscriber):
        handleTerminated(deadSubscriber);
        return Behavior.same();

      case PublishEvent(:final event, :final topic):
        publishToTypes(event);
        publishToTopic(event, topic);
        return Behavior.same();
    }
  });
}

/// Ergonomic, type-safe client facade wrapping an [ActorRef<EventBusMsg>].
///
/// Simplifies publishing domain events, registering typed subscribers, and
/// managing subscription lifecycles without manually constructing
/// [EventBusMsg] envelopes. Obtain an instance via [ActorEventBus.spawn] or
/// `ActorContext.spawnEventBus`.
final class ActorEventBus {
  /// [ActorSystem] hosting the underlying event-bus actor and dispatching
  /// messages.
  final ActorSystem system;

  /// Underlying [ActorRef<EventBusMsg>] for direct actor messaging or
  /// `DeathWatch` registration.
  final ActorRef<EventBusMsg> ref;

  /// Spawns a root-level [ActorEventBus] actor named [name] inside [system]
  /// (defaults to `'EventBus'`).
  factory ActorEventBus.spawn(
    ActorSystem system, {
    String name = 'EventBus',
  }) {
    final ref = system.spawn<EventBusMsg>(name, createEventBusBehavior);
    return ActorEventBus._(system, ref);
  }

  ActorEventBus._(this.system, this.ref);

  /// Broadcasts [event] to all matching subscribers (and optionally [topic] subscribers).
  void publish(Object event, {String? topic}) {
    system.send(ref, PublishEvent(event, topic: topic));
  }

  /// Subscribes [subscriber] to all events of type [E].
  void subscribe<E>(
    ActorRef<E> subscriber, {
    bool matchSubtypes = true,
  }) {
    system.send(
      ref,
      SubscribeType<E>(subscriber, matchSubtypes: matchSubtypes),
    );
  }

  /// Subscribes [subscriber] to events published on [topic].
  void subscribeTopic<E>(String topic, ActorRef<E> subscriber) {
    system.send(ref, SubscribeTopic<E>(topic, subscriber));
  }

  /// Unsubscribes [subscriber] from [topic], or from all subscriptions if [topic] is null.
  void unsubscribe(AnyActorRef subscriber, {String? topic}) {
    system.send(ref, UnsubscribeBus(subscriber, topic: topic));
  }
}

/// Sealed base protocol for all control and publish messages accepted by an
/// [ActorEventBus] actor.
sealed class EventBusMsg {}

/// Publishes [event] to all matching type-based subscribers (and to
/// topic-scoped subscribers when [topic] is provided).
///
/// The bus matches subscribers registered for the exact runtime type of
/// [event] (or any supertype when registered with `matchSubtypes: true`),
/// optionally filtered by [topic].
final class PublishEvent extends EventBusMsg {
  /// Domain event payload to be delivered to matching subscribers.
  final Object event;

  /// Optional named topic channel scoping delivery exclusively to subscribers
  /// registered for this topic (or `null` for untopic type-based dispatch).
  final String? topic;

  PublishEvent(this.event, {this.topic});
}

/// Subscribes [subscriber] to domain events of type [E] published under the
/// named [topic].
///
/// The bus automatically monitors [subscriber] via `DeathWatch` and cleans up
/// this subscription when [subscriber] terminates.
final class SubscribeTopic<E> extends EventBusMsg {
  /// Named topic channel to listen to.
  final String topic;

  /// Target actor reference that will receive matching events published on
  /// [topic].
  final ActorRef<E> subscriber;

  /// Creates a [SubscribeTopic] command registering [subscriber] on [topic].
  SubscribeTopic(this.topic, this.subscriber);

  /// Forwards [event] cast as [E] to [subscriber] using [ctx].
  void deliver(ActorContext<EventBusMsg> ctx, Object event) {
    ctx.send(subscriber, event as E);
  }

  /// Returns `true` if [event] is a compatible subtype of [E] (`event is E`).
  bool matches(Object event) => event is E;
}

/// Subscribes [subscriber] to all published domain events matching type [E].
///
/// The bus automatically monitors [subscriber] via `DeathWatch` and cleans up
/// this subscription when [subscriber] terminates.
final class SubscribeType<E> extends EventBusMsg {
  /// Target actor reference that will receive matching events of type [E].
  final ActorRef<E> subscriber;

  /// Whether subtypes of [E] (`event is E`) should also be delivered to
  /// [subscriber], or only events whose exact runtime type equals [E]
  /// (`event.runtimeType == E`).
  final bool matchSubtypes;

  /// Creates a [SubscribeType] command registering [subscriber] for events of
  /// type [E] (with [matchSubtypes] defaulting to `true`).
  SubscribeType(this.subscriber, {this.matchSubtypes = true});

  /// Forwards [event] cast as [E] to [subscriber] using [ctx].
  void deliver(ActorContext<EventBusMsg> ctx, Object event) {
    ctx.send(subscriber, event as E);
  }

  /// Returns `true` if [event] matches [E] according to [matchSubtypes].
  bool matches(Object event) {
    return matchSubtypes ? event is E : event.runtimeType == E;
  }
}

/// Unsubscribes [subscriber] from a specific named [topic], or removes all
/// type and topic subscriptions held by [subscriber] when [topic] is `null`.
///
/// Automatically stops watching [subscriber] via `DeathWatch` once no
/// remaining subscriptions exist for that actor.
final class UnsubscribeBus extends EventBusMsg {
  /// Target actor reference whose subscription(s) should be removed.
  final AnyActorRef subscriber;

  /// Optional named topic channel to unsubscribe from, or `null` to remove
  /// every active type and topic subscription for [subscriber].
  final String? topic;

  /// Creates an [UnsubscribeBus] command removing [subscriber] from [topic]
  /// (or from all subscriptions when [topic] is omitted).
  UnsubscribeBus(this.subscriber, {this.topic});
}

final class _SubscriberTerminated extends EventBusMsg {
  final AnyActorRef deadSubscriber;

  _SubscriberTerminated(this.deadSubscriber);
}
