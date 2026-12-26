## Isolated Execution (`Isolate` & Pluggable Adapters)

Offload CPU-bound computations or stateful actors to dedicated background execution environments without blocking the main event loop. The runtime separates actor proxy coordination from physical transport primitives via a **Ports & Adapters** architecture (`DuplexChannel` + `LifecycleMonitor` + `HostAdapter`).

### 1. Stateful Isolated Actors (`spawnInIsolate`)

Use `spawnInIsolate` (from `package:actor_runtime/extensions/isolate_actor.dart`) to run a full stateful actor inside a dedicated Dart VM `Isolate`. All `ask`, `askAsync`, `send`, `DeathWatch`, and `Supervisor` semantics work transparently across the isolate boundary.

```dart
import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_actor.dart';

sealed class MathMsg implements IMessageEnvelope {}

final class ComputePrimes extends MathMsg with MessageEnvelope<MathMsg, int> {
  final int max;
  ComputePrimes(this.max);
}

Behavior<MathMsg> mathActor(ActorContext<MathMsg> ctx) {
  return Behavior((msg) {
    switch (msg) {
      case ComputePrimes(:final max):
        msg.reply(ctx, countPrimes(max));
        return Behavior.same();
    }
  });
}

Future<void> main() async {
  final system = ActorSystem();
  final worker = system.spawnInIsolate<MathMsg>('MathWorker', mathActor);

  final primes = await system.askAsync(worker, ComputePrimes(1000000));
  print('Primes found: \$primes');

  system.stop(worker);
  system.terminateAll();
}
```

### 2. One-Shot Background Tasks (`spawnIsolateWorker`)

Use `spawnIsolateWorker` (from `package:actor_runtime/extensions/isolate_worker.dart`) for single-execution synchronous or `Future`-returning tasks with automatic isolate teardown upon completion or timeout.

```dart
import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/isolate_worker.dart';

void main() {
  final system = ActorSystem();

  final worker = system.spawnIsolateWorker<int, int>(
    'PrimeTask',
    500000,
    (limit) => countPrimes(limit),
    timeout: const Duration(seconds: 5),
    onDone: (count) => print('Result: \$count'),
    onError: (error, stack) => print('Failed: \$error'),
  );

  // Optional early cancellation:
  // worker.stop();
}
```

### 3. Platform-Agnostic Isolation (`spawnIsolated` & Custom `HostAdapter`)

For non-VM targets (such as browser `WebWorker`s, FFI threads, or fast deterministic unit tests), import `package:actor_runtime/extensions/isolated_actor.dart` and supply a custom `HostAdapter`:

* **`IsolateHostAdapter`** — Dart VM `Isolate` transport (default for `spawnInIsolate`).
* **`InMemoryHostAdapter`** — single-threaded in-memory transport with `deferLaunch` and `simulateAbruptExit()` hooks for fast unit testing without OS threads.
* **Custom `HostAdapter` / `WorkerAdapter`** — implement a thin pair of adapters wrapping your platform's message ports into a `DuplexChannel` to reuse the entire actor proxy, multiplexing, and lifecycle monitoring stack automatically.

### 4. Deterministic Testing with `ActorTestKit` & `InMemoryHostAdapter`

Test isolated actors synchronously in a single thread without spawning OS isolates by passing `InMemoryHostAdapter` to `spawnIsolated`:

* **`deferLaunch: true` & `completePendingLaunch()`**: Pause worker startup to verify pre-launch message buffering and early cancellation (`BEFORE` phase).
* **`simulateAbruptExit()`**: Simulate sudden container termination (equivalent to `Isolate.kill` or browser worker crashes) to verify `DeathWatch` notifications and in-flight `ask` error handling (`DURING` phase).

```dart
import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/isolated_actor.dart';
import 'package:test/test.dart';

void main() {
  test('buffers messages before worker launch completes', () async {
    final kit = ActorTestKit();
    final adapter = InMemoryHostAdapter(
      deferLaunch: true,
      scheduler: kit.scheduler,
    );

    final worker = kit.system.spawnIsolated<MathMsg>(
      'TestMathWorker',
      mathActor,
      adapter: adapter,
    );

    // Queued in LifecycleMonitor while launch is deferred
    final replyFuture = kit.system.askAsync(worker, ComputePrimes(100));
    kit.flush();

    // Release launch gate and pump mailboxes
    adapter.completePendingLaunch();
    for (var i = 0; i < 6; i++) {
      kit.flush();
      kit.advanceTime(Duration.zero);
      await Future<void>.delayed(const Duration(milliseconds: 2));
    }
    kit.flush();

    expect(await replyFuture, 25);
    kit.disposeAndVerify();
  });
}
```
