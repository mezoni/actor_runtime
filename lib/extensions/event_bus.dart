import '../actors.dart';

/// Creates a Pub-Sub [Behavior<EventBusMsg>] that routes published domain events
/// to matching subscribers and automatically purges terminated subscribers via
/// DeathWatch.
Behavior<EventBusMsg> createEventBusBehavior(ActorContext<EventBusMsg> ctx) {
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

/// Ergonomic client wrapper around an [ActorRef<EventBusMsg>].
final class ActorEventBus {
  final ActorSystem system;

  final ActorRef<EventBusMsg> ref;

  /// Spawns a root [ActorEventBus] inside [system].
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

/// Protocol messages accepted by an [ActorEventBus] actor.
sealed class EventBusMsg {}

/// Publishes [event] to all matching type-based subscribers (and to [topic]
/// subscribers if [topic] is provided).
final class PublishEvent extends EventBusMsg {
  final Object event;

  final String? topic;

  PublishEvent(this.event, {this.topic});
}

/// Subscribes [subscriber] to events published under [topic].
final class SubscribeTopic<E> extends EventBusMsg {
  final String topic;

  final ActorRef<E> subscriber;

  SubscribeTopic(this.topic, this.subscriber);

  void deliver(ActorContext<EventBusMsg> ctx, Object event) {
    ctx.send(subscriber, event as E);
  }

  bool matches(Object event) => event is E;
}

/// Subscribes [subscriber] to all published events matching type [E].
final class SubscribeType<E> extends EventBusMsg {
  final ActorRef<E> subscriber;

  final bool matchSubtypes;

  SubscribeType(this.subscriber, {this.matchSubtypes = true});

  void deliver(ActorContext<EventBusMsg> ctx, Object event) {
    ctx.send(subscriber, event as E);
  }

  bool matches(Object event) {
    return matchSubtypes ? event is E : event.runtimeType == E;
  }
}

/// Unsubscribes [subscriber] from a specific [topic], or from all subscriptions
/// when [topic] is omitted.
final class UnsubscribeBus extends EventBusMsg {
  final AnyActorRef subscriber;

  final String? topic;

  UnsubscribeBus(this.subscriber, {this.topic});
}

final class _SubscriberTerminated extends EventBusMsg {
  final AnyActorRef deadSubscriber;

  _SubscriberTerminated(this.deadSubscriber);
}
