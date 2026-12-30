import '../actors.dart';

/// Creates a typed Pub-Sub [Behavior] that routes published domain events of
/// type [EventBusMsg] to matching subscribers and automatically purges
/// terminated subscribers via `DeathWatch`.
///
/// Coordinates subscriptions and message delivery inside [ctx]:
/// - **Exact & polymorphic matching:** Routes events by exact runtime type
///   by default, or across subtype hierarchies (`event is Event`) when a
///   subscriber registers with `matchSubtypes: true`.
/// - **Optional topic filtering:** Supports named string topics so
///   subscribers can scope delivery to specific channels or subjects.
/// - **Re-entrant safety & automatic lifecycle cleanup:** Snapshots matching
///   subscriptions before dispatch so subscribers can safely subscribe or
///   unsubscribe mid-delivery, and monitors every subscriber via `DeathWatch`
///   to purge all of its type and topic subscriptions automatically when it
///   stops—preventing memory leaks and `DeadLetter` warnings without manual
///   cleanup.
///
/// - [ctx]: The [ActorContext] associated with the event bus actor managing
///   subscriptions and event dispatch.
Behavior<EventBusMsg> createEventBusBehavior(
  ActorContext<EventBusMsg> ctx,
) {
  final typeSubscriptions = <SubscribeType<Object?>>[];
  final topicSubscriptions = <String, List<SubscribeTopic<Object?>>>{};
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

  void addTypeSubscription(SubscribeType<Object?> sub) {
    typeSubscriptions.removeWhere(
      (s) => s.subscriber == sub.subscriber && s.runtimeType == sub.runtimeType,
    );

    typeSubscriptions.add(sub);
    syncWatch(sub.subscriber);
  }

  void addTopicSubscription(SubscribeTopic<Object?> sub) {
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

/// Type-safe client service and facade wrapping an underlying event-bus actor.
///
/// Decouples event producers from consumers by broadcasting domain events
/// without requiring direct references between actors. Tracks all registered
/// subscribers via `DeathWatch` and automatically purges their type and topic
/// subscriptions when they terminate—preventing memory leaks and `DeadLetter`
/// warnings without manual cleanup.
///
/// Create and start an instance using [ActorEventBus.spawn].
final class ActorEventBus {
  /// The [ActorSystem] hosting the underlying event-bus actor and dispatching
  /// messages.
  final ActorSystem system;

  /// The underlying [ActorRef] for direct [EventBusMsg] messaging or
  /// `DeathWatch` registration.
  final ActorRef<EventBusMsg> ref;

  /// Spawns a root-level event-bus actor inside [system] and returns an
  /// [ActorEventBus] facade bound to it.
  ///
  /// - [system]: The [ActorSystem] in which the event-bus actor will be
  ///   spawned and supervised.
  /// - [name]: A unique name identifying the event-bus actor within [system]
  ///   (defaults to `'EventBus'`).
  factory ActorEventBus.spawn(
    ActorSystem system, {
    String name = 'EventBus',
  }) {
    final ref = system.spawn<EventBusMsg>(name, createEventBusBehavior);
    return ActorEventBus._(system, ref);
  }

  ActorEventBus._(this.system, this.ref);

  /// Broadcasts [event] asynchronously to all matching type and topic
  /// subscribers.
  ///
  /// - [event]: The domain event payload to deliver to registered subscribers.
  /// - [topic]: An optional named channel (such as `'orders.vip'`). When
  ///   provided, only subscribers registered for [topic] whose payload type
  ///   accepts [event] receive the message; when `null`, [event] is routed to
  ///   matching type-based subscribers.
  void publish(Object event, {String? topic}) {
    system.send(ref, PublishEvent(event, topic: topic));
  }

  /// Subscribes [subscriber] to domain events matching type [E].
  ///
  /// The bus automatically monitors [subscriber] via `DeathWatch` and purges
  /// this subscription if [subscriber] stops—requiring no manual cleanup.
  ///
  /// - [subscriber]: The target [ActorRef] receiving matching events of type [E].
  /// - [matchSubtypes]: When `true` (default), delivers any event that is a
  ///   subtype of [E] (`event is E`). When `false`, delivers only events whose
  ///   exact runtime type equals [E].
  void subscribe<E>(
    ActorRef<E> subscriber, {
    bool matchSubtypes = true,
  }) {
    system.send(
      ref,
      SubscribeType<E>(subscriber, matchSubtypes: matchSubtypes),
    );
  }

  /// Subscribes [subscriber] to events published on [topic] whose payload is
  /// compatible with type [E].
  ///
  /// The bus automatically monitors [subscriber] via `DeathWatch` and purges
  /// this topic subscription if [subscriber] stops—requiring no manual cleanup.
  ///
  /// - [topic]: The named channel to listen to (such as `'orders.vip'`).
  /// - [subscriber]: The target [ActorRef] receiving matching payloads of type
  ///   [E] published to [topic].
  void subscribeTopic<E>(String topic, ActorRef<E> subscriber) {
    system.send(ref, SubscribeTopic<E>(topic, subscriber));
  }

  /// Removes active subscriptions for [subscriber].
  ///
  /// Note that explicit unsubscription is optional when stopping an actor, as
  /// `DeathWatch` automatically purges all subscriptions upon termination.
  ///
  /// - [subscriber]: The actor reference to detach from the event bus.
  /// - [topic]: When provided, removes only subscriptions for [subscriber] on
  ///   that specific channel; when `null` (default), removes all type and topic
  ///   subscriptions registered for [subscriber].
  void unsubscribe(AnyActorRef subscriber, {String? topic}) {
    system.send(ref, UnsubscribeBus(subscriber, topic: topic));
  }
}

/// Sealed base protocol for all control and publish messages accepted by an
/// [ActorEventBus] actor.
sealed class EventBusMsg {}

/// Publishes [event] to matching type-based subscribers, or to topic-scoped
/// subscribers when [topic] is provided.
///
/// The bus matches subscribers registered for the exact runtime type of
/// [event] (or any supertype when registered with `matchSubtypes: true`),
/// optionally scoped to [topic].
final class PublishEvent extends EventBusMsg {
  /// The domain event payload to be delivered to matching subscribers.
  final Object event;

  /// An optional named topic channel scoping delivery exclusively to
  /// subscribers registered for this topic, or `null` for untopic type-based
  /// dispatch.
  final String? topic;

  /// Creates a [PublishEvent] envelope carrying [event] and an optional
  /// [topic] filter.
  PublishEvent(this.event, {this.topic});
}

/// Subscribes [subscriber] to domain events compatible with type [E] published
/// under the named [topic].
///
/// The bus automatically monitors [subscriber] via `DeathWatch` and purges
/// this subscription when [subscriber] terminates—preventing memory leaks and
/// `DeadLetter` warnings without manual cleanup.
final class SubscribeTopic<E> extends EventBusMsg {
  /// The named topic channel to listen to.
  final String topic;

  /// The target actor reference that will receive matching events published on
  /// [topic].
  final ActorRef<E> subscriber;

  /// Creates a [SubscribeTopic] command registering [subscriber] on [topic].
  SubscribeTopic(this.topic, this.subscriber);

  /// Forwards [event] cast as [E] to [subscriber] through [ctx].
  void deliver(ActorContext<EventBusMsg> ctx, Object event) {
    ctx.send(subscriber, event as E);
  }

  /// Returns `true` if [event] is a compatible subtype of [E] (`event is E`).
  bool matches(Object event) => event is E;
}

/// Subscribes [subscriber] to published domain events matching type [E].
///
/// The bus automatically monitors [subscriber] via `DeathWatch` and purges
/// this subscription when [subscriber] terminates—preventing memory leaks and
/// `DeadLetter` warnings without manual cleanup.
final class SubscribeType<E> extends EventBusMsg {
  /// The target actor reference that will receive matching events of type [E].
  final ActorRef<E> subscriber;

  /// Whether subtypes of [E] (`event is E`) should also be delivered to
  /// [subscriber], or only events whose exact runtime type equals [E]
  /// (`event.runtimeType == E`).
  final bool matchSubtypes;

  /// Creates a [SubscribeType] command registering [subscriber] for events of
  /// type [E], with [matchSubtypes] defaulting to `true`.
  SubscribeType(this.subscriber, {this.matchSubtypes = true});

  /// Forwards [event] cast as [E] to [subscriber] through [ctx].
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
/// Automatically unmonitors [subscriber] via `DeathWatch` once no active
/// subscriptions remain for that actor. Note that explicit unsubscription is
/// unnecessary when stopping an actor, as `DeathWatch` purges its
/// subscriptions automatically upon termination.
final class UnsubscribeBus extends EventBusMsg {
  /// The target actor reference whose subscriptions should be removed.
  final AnyActorRef subscriber;

  /// An optional named topic channel to unsubscribe from, or `null` to remove
  /// every active type and topic subscription for [subscriber].
  final String? topic;

  /// Creates an [UnsubscribeBus] command detaching [subscriber] from [topic],
  /// or from all subscriptions when [topic] is omitted.
  UnsubscribeBus(this.subscriber, {this.topic});
}

/// Internal `DeathWatch` notification signaling that [deadSubscriber] has
/// terminated and all of its remaining subscriptions should be purged.
final class _SubscriberTerminated extends EventBusMsg {
  final AnyActorRef deadSubscriber;

  _SubscriberTerminated(this.deadSubscriber);
}
