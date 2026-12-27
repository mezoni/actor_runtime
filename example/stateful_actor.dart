import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/stateful.dart';

final class ProfileState {
  final String name;
  final int unreadNotifications;

  const ProfileState({
    required this.name,
    required this.unreadNotifications,
  });

  @override
  bool operator ==(Object other) =>
      identical(this, other) ||
      (other is ProfileState &&
          name == other.name &&
          unreadNotifications == other.unreadNotifications);

  @override
  int get hashCode => Object.hash(name, unreadNotifications);
}

sealed class ProfileCmd {}

final class RenameUser extends ProfileCmd {
  final String newName;
  RenameUser(this.newName);
}

final class IncrementBadge extends ProfileCmd {}

Future<void> main() async {
  final system = ActorSystem();

  final profileActor = system.spawnStateful<ProfileCmd, ProfileState>(
    'UserProfile',
    initialState: const ProfileState(name: 'Alice', unreadNotifications: 0),
    onCommand: (ctx, state, cmd) {
      return switch (cmd) {
        RenameUser(:final newName) => ProfileState(
            name: newName,
            unreadNotifications: state.unreadNotifications,
          ),
        IncrementBadge() => ProfileState(
            name: state.name,
            unreadNotifications: state.unreadNotifications + 1,
          ),
      };
    },
  );

  // Header widget cares ONLY about `name` — badge updates will NOT trigger it!
  final headerSub = profileActor.selectState<ProfileState, String>(
    system,
    selector: (s) => s.name,
    observer: ActorObserver(
      onData: (name) => print('[Header UI] Rebuilt with name: $name'),
    ),
  );

  // Badge widget cares ONLY about `unreadNotifications`
  final badgeStreamSub = profileActor
      .toSelectedStream<ProfileState, int>(
        system,
        selector: (s) => s.unreadNotifications,
      )
      .listen((count) => print('[Badge UI] Rebuilt with count: $count'));

  system.send(profileActor, IncrementBadge()); // Triggers ONLY Badge UI
  system.send(profileActor, IncrementBadge()); // Triggers ONLY Badge UI
  system.send(profileActor, RenameUser('Bob')); // Triggers ONLY Header UI

  await Future<void>.delayed(const Duration(milliseconds: 200));

  headerSub.unsubscribe();
  await badgeStreamSub.cancel();

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}
