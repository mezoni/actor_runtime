import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/event_bus.dart';

sealed class DomainEvent {}

final class OrderPaid extends DomainEvent {
  final String orderId;
  final double total;
  OrderPaid(this.orderId, this.total);
}

final class UserLoggedIn extends DomainEvent {
  final String username;
  UserLoggedIn(this.username);
}

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);
  final bus = ActorEventBus.spawn(system);

  // 1. Exact type subscription: receives ONLY OrderPaid events
  final emailActor = system.spawn<OrderPaid>('EmailService', (ctx) {
    return Behavior((event) {
      print(
        '[EmailService] Sending receipt for ${event.orderId} (\$${event.total})',
      );
      return Behavior.same();
    });
  });
  bus.subscribe<OrderPaid>(emailActor);

  // 2. Base type subscription: receives ALL DomainEvent subtypes
  final auditActor = system.spawn<DomainEvent>('AuditLog', (ctx) {
    return Behavior((event) {
      print('[AuditLog] Recorded event: ${event.runtimeType}');
      return Behavior.same();
    });
  });
  bus.subscribe<DomainEvent>(auditActor, matchSubtypes: true);

  // 3. Topic subscription: receives events published specifically to 'orders.vip'
  final vipAlerts = system.spawn<OrderPaid>('VipAlerts', (ctx) {
    return Behavior((event) {
      print('[VipAlerts] High-value order ${event.orderId}!');
      return Behavior.same();
    });
  });
  bus.subscribeTopic<OrderPaid>('orders.vip', vipAlerts);

  // Publish events without knowing who is listening
  bus.publish(UserLoggedIn('alice'));
  bus.publish(OrderPaid('ORD-1', 25.0));
  bus.publish(OrderPaid('ORD-2', 999.0), topic: 'orders.vip');

  await Future<void>.delayed(const Duration(milliseconds: 20));

  // 4. Automatic DeathWatch cleanup: stopping a subscriber purges its
  // subscriptions automatically without manual unsubscribe or DeadLetters.
  system.stop(vipAlerts);
  await Future<void>.delayed(const Duration(milliseconds: 20));

  bus.publish(OrderPaid('ORD-3', 5000.0), topic: 'orders.vip');

  await Future<void>.delayed(const Duration(milliseconds: 200));
  system.terminateAll();
}
