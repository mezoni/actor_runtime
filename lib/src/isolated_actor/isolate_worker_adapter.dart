import 'dart:async';
import 'dart:isolate';
import 'duplex_channel.dart';
import 'isolate_raw_pipe.dart';
import 'worker_adapters.dart';

/// Worker-side adapter instantiated inside the spawned Dart VM [Isolate].

final class IsolateWorkerAdapter implements WorkerAdapter {
  const IsolateWorkerAdapter();

  @override
  Future<void> bootstrap<Init>({
    required Object? rawBootstrapHandle,
    required IsolatedEntryPoint<Init> entryPoint,
    required Init init,
  }) async {
    final hostHandshakePort = rawBootstrapHandle! as SendPort;
    final workerHandshakePort = ReceivePort();
    final workerDataPort = ReceivePort();
    final hostDataPortCompleter = Completer<SendPort>();

    final handshakeSub = workerHandshakePort.listen((msg) {
      if (msg is SendPort && !hostDataPortCompleter.isCompleted) {
        hostDataPortCompleter.complete(msg);
      }
    });

    final SendPort hostDataPort;
    try {
      hostHandshakePort.send((
        workerHandshakePort.sendPort,
        workerDataPort.sendPort,
      ));
      hostDataPort = await hostDataPortCompleter.future;
    } finally {
      await handshakeSub.cancel();
      workerHandshakePort.close();
    }

    final pipe = IsolateRawPipe(outPort: hostDataPort, inPort: workerDataPort);
    final channel = DuplexChannel(pipe);
    final env = WorkerEnvironment(channel);

    _runGuardedEntryPoint(env, entryPoint, init);
  }

  void _runGuardedEntryPoint<Init>(
    WorkerEnvironment env,
    IsolatedEntryPoint<Init> entryPoint,
    Init init,
  ) {
    unawaited(runZonedGuarded(
      () => _invokeEntryPoint(env, entryPoint, init),
      (error, stackTrace) => _onUncaughtZoneError(env, error, stackTrace),
    ));
  }

  Future<void> _invokeEntryPoint<Init>(
    WorkerEnvironment env,
    IsolatedEntryPoint<Init> entryPoint,
    Init init,
  ) async {
    try {
      await entryPoint(env, init);
    } catch (error, stackTrace) {
      await env.failWithCrash(error, stackTrace);
    }
  }

  void _onUncaughtZoneError(
    WorkerEnvironment env,
    Object error,
    StackTrace stackTrace,
  ) {
    unawaited(env.failWithCrash(error, stackTrace));
  }
}
