import 'dart:async';

import '../actors.dart';
import '../src/isolated_actor/isolate_host_adapter.dart';
import 'isolated_worker.dart';

export '../src/isolated_actor/isolate_host_adapter.dart'
    show IsolateHostAdapter;
export 'isolated_worker.dart';

/// Dart VM alias for [IsolatedWorker] backed by a physical `Isolate`.
typedef IsolateWorker = IsolatedWorker;

/// Dart VM convenience extension on [ActorSystem] for offloading single-execution
/// synchronous or asynchronous tasks to dedicated background `Isolate`s.
extension IsolateWorkerExtension on ActorSystem {
  /// Spawns a background [IsolateWorker] named [name] that immediately executes
  /// [task] with [input] inside a dedicated physical `Isolate`.
  IsolateWorker spawnIsolateWorker<Req, Res>(
    String name,
    Req input,
    FutureOr<Res> Function(Req message) task, {
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    Duration? timeout,
  }) {
    return spawnIsolatedWorker<Req, Res>(
      name,
      input,
      task,
      adapter: IsolateHostAdapter(debugName: name),
      onDone: onDone,
      onError: onError,
      timeout: timeout,
    );
  }
}
