import '../actors.dart';
import '../src/isolated_actor/isolate_host_adapter.dart';
import 'isolated_actor.dart';

export '../src/isolated_actor/isolate_host_adapter.dart'
    show IsolateHostAdapter;
export 'isolated_actor.dart';

/// Dart VM convenience extension on [ActorSystem] for spawning actors inside
/// dedicated physical [Isolate]s.
extension IsolateActorExtension on ActorSystem {
  /// Spawns a root-level proxy actor named [name] on this [ActorSystem] that
  /// executes [factory] inside a dedicated physical Dart [Isolate].
  ActorRef<Msg> spawnInIsolate<Msg extends IMessageEnvelope>(
    String name,
    BehaviorFactory<Msg> factory,
  ) {
    return spawnIsolated<Msg>(
      name,
      factory,
      adapter: IsolateHostAdapter(debugName: name),
    );
  }
}
