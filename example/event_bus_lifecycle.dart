import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/event_bus.dart';

sealed class AppEvent {}

final class UserLoggedIn extends AppEvent {
  final String username;
  UserLoggedIn(this.username);
}

final class UserLoggedOut extends AppEvent {}

final class CartUpdated extends AppEvent {
  final int itemCount;
  CartUpdated(this.itemCount);
}

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);
  final bus = ActorEventBus.spawn(system);

  // 1. Global analytics actor: lives for the entire app session
  final analytics = system.spawn<AppEvent>('AppAnalytics', (ctx) {
    return Behavior((event) {
      print('[Analytics] Tracked ${event.runtimeType}');
      return Behavior.same();
    });
  });
  bus.subscribe<AppEvent>(analytics, matchSubtypes: true);

  // 2. Screen-scoped actor: lives only while the screen is mounted
  final profileScreen = system.spawn<UserLoggedIn>('ProfileScreen', (ctx) {
    return Behavior((event) {
      print('[ProfileScreen] Rendering profile for @${event.username}');
      return Behavior.same();
    });
  });
  bus.subscribe<UserLoggedIn>(profileScreen);

  // 3. Topic subscriber for a specific UI widget (e.g., AppBar cart badge)
  final cartBadge = system.spawn<CartUpdated>('CartBadgeWidget', (ctx) {
    return Behavior((event) {
      print('[CartBadge] Badge count -> ${event.itemCount}');
      return Behavior.same();
    });
  });
  bus.subscribeTopic<CartUpdated>('ui.cart_badge', cartBadge);

  bus.publish(UserLoggedIn('alice'));
  bus.publish(CartUpdated(3), topic: 'ui.cart_badge');

  await Future<void>.delayed(const Duration(milliseconds: 20));

  // Simulate screen dispose: stopping the actor automatically removes its
  // subscriptions via DeathWatch—preventing memory leaks and stale UI updates.
  print('\n--- Closing ProfileScreen ---');
  system.stop(profileScreen);
  await Future<void>.delayed(const Duration(milliseconds: 20));

  bus.publish(UserLoggedIn('bob'));
  bus.publish(UserLoggedOut());

  await Future<void>.delayed(const Duration(milliseconds: 200));
  system.terminateAll();
}
