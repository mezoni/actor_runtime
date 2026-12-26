import 'duplex_channel.dart';
import 'in_memory_raw_pipe.dart';
import 'worker_adapters.dart';

/// Worker-side in-memory adapter paired with [InMemoryHostAdapter].
final class InMemoryWorkerAdapter implements WorkerAdapter {
  const InMemoryWorkerAdapter();

  @override
  Future<void> bootstrap<Init>({
    required Object? rawBootstrapHandle,
    required IsolatedEntryPoint<Init> entryPoint,
    required Init init,
  }) async {
    final workerPipe = rawBootstrapHandle! as InMemoryRawPipe;
    final env = WorkerEnvironment(DuplexChannel(workerPipe));

    try {
      await entryPoint(env, init);
    } catch (error, stackTrace) {
      await env.failWithCrash(error, stackTrace);
    }
  }
}
