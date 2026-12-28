import 'dart:async';
import 'dart:collection';
import 'dart:isolate';

import '../actors.dart';

Future<void> _isolateWorkerEntry<Msg extends IMessageEnvelope>(
  _WorkerInit<Msg> init,
) async {
  await Future<void>.delayed(Duration.zero);
  _WorkerRuntime<Msg>(init).start();
}

/// Exception thrown when an actor running inside a background [Isolate] fails
/// with an error that cannot be sent directly across isolate boundaries (or
/// exits unexpectedly without completing normally).
///
/// Preserves the formatted error [message] and original [stackTrace] captured
/// inside the worker isolate so callers and supervisors on the host
/// [ActorSystem] can inspect or escalate the failure safely.
final class RemoteError implements Exception {
  /// Human-readable description of the unhandled exception or unexpected exit
  /// captured in the worker isolate.
  final String message;

  /// Stack trace recorded inside the worker isolate when the failure occurred.
  final StackTrace stackTrace;

  RemoteError(this.message, [String stackTraceString = ''])
      : stackTrace = stackTraceString.isEmpty
            ? StackTrace.empty
            : StackTrace.fromString(stackTraceString);

  @override
  String toString() => 'RemoteError: $message';
}

final class _IsolateCompleted {
  const _IsolateCompleted();
}

final class _IsolateCrashed {
  final Object error;
  final StackTrace stackTrace;

  _IsolateCrashed(this.error, this.stackTrace);
}

final class _IsolateProxySession<Msg extends IMessageEnvelope> {
  final ActorSystem system;
  final String name;
  final BehaviorFactory<Msg> factory;

  final ReceivePort _mainPort = ReceivePort();
  final ListQueue<_RemoteEnvelope<Msg>> _pending = ListQueue();
  final Set<ReceivePort> _replyPorts = {};

  late final ActorRef<Object?> _rawProxyRef;
  Isolate? _isolate;
  SendPort? _workerPort;

  bool _stopped = false;
  bool _flushScheduled = false;
  bool _flushing = false;

  _IsolateProxySession({
    required this.system,
    required this.name,
    required this.factory,
  });

  ActorRef<Msg> start() {
    _rawProxyRef = system.spawn<Object?>(
      name,
      (ctx) {
        ctx.onStop(_terminateLocal);
        return Behavior<Object?>(_onProxyMessage);
      },
    );

    _mainPort.listen(_onMainPortEvent);
    _spawnIsolate();
    return ActorRef<Msg>.castFrom(_rawProxyRef);
  }

  void _closeAllReplyPorts() {
    if (_replyPorts.isEmpty) {
      return;
    }

    final snapshot = _replyPorts.toList(growable: false);
    _replyPorts.clear();
    for (var i = 0; i < snapshot.length; i++) {
      snapshot[i].close();
    }
  }

  SendPort? _createReplyPortIfNeeded(AnyActorRef hostReplyRef) {
    if (_stopped) {
      return null;
    }

    final receiver = ReceivePort();
    _replyPorts.add(receiver);

    receiver.listen((reply) => _onReplyReceived(receiver, hostReplyRef, reply));
    system.onTerminated(
      hostReplyRef,
      (_, __) => _disposeReplyPort(receiver),
    );

    return receiver.sendPort;
  }

  void _disposeReplyPort(ReceivePort port) {
    if (_replyPorts.remove(port)) {
      port.close();
    }
  }

  void _enqueueEnvelope(_RemoteEnvelope<Msg> envelope) {
    if (_stopped) {
      return;
    }

    _pending.addLast(envelope);
    _scheduleFlush();
  }

  void _failProxy(Object error, StackTrace stackTrace) {
    _terminateLocal();
    if (system.activeActors.contains(_rawProxyRef)) {
      system.send(_rawProxyRef, _ProxyCrashSignal(error, stackTrace));
    }
  }

  void _flush() {
    _flushScheduled = false;
    final port = _workerPort;
    if (_stopped || port == null || _flushing) {
      return;
    }

    _flushing = true;
    try {
      while (!_stopped && _pending.isNotEmpty) {
        port.send(_pending.removeFirst());
      }
    } finally {
      _flushing = false;
    }
  }

  void _handleUnexpectedExit() {
    _isolate = null;
    if (_stopped) {
      return;
    }

    final error = RemoteError(
      'Isolate "$name" exited unexpectedly without completing',
      '',
    );
    _failProxy(error, StackTrace.empty);
  }

  void _onIsolateSpawned(Isolate spawned) {
    if (_stopped) {
      spawned.kill(priority: Isolate.immediate);
      return;
    }
    _isolate = spawned;
  }

  void _onIsolateSpawnFailed(Object error, StackTrace stackTrace) {
    _failProxy(error, stackTrace);
  }

  void _onMainPortEvent(Object? message) {
    if (message == null) {
      _handleUnexpectedExit();
      return;
    }

    if (_stopped) {
      return;
    }

    switch (message) {
      case _IsolateReady(:final workerPort):
        _workerPort = workerPort;
        _scheduleFlush();

      case _IsolateCompleted():
        _terminateLocal();
        system.stop(_rawProxyRef);

      case _IsolateCrashed(:final error, :final stackTrace):
        _failProxy(error, stackTrace);

      case [final errorText, final stackText]:
        final error = RemoteError(
          errorText?.toString() ?? 'Isolate "$name" crashed',
          stackText?.toString() ?? '',
        );
        _failProxy(error, error.stackTrace);
    }
  }

  Behavior<Object?> _onProxyMessage(Object? rawMsg) {
    if (rawMsg is _ProxyCrashSignal) {
      Error.throwWithStackTrace(rawMsg.error, rawMsg.stackTrace);
    }

    final msg = rawMsg as Msg;
    final env = msg.getMessageEnvelope();
    final replyPort = switch (MessageEnvelopeUtils.getContract(env)) {
      MessagingContract.withReply => _createReplyPortIfNeeded(
          MessageEnvelopeUtils.getReplyTo(env),
        ),
      MessagingContract.noReply => null,
      MessagingContract.unbound => throw StateError(
          'Message ${msg.runtimeType} has unbound contract.',
        ),
    };
    _enqueueEnvelope(_RemoteEnvelope<Msg>(msg, replyPort));
    return Behavior.same();
  }

  void _onReplyReceived(
    ReceivePort receiver,
    AnyActorRef hostReplyRef,
    Object? reply,
  ) {
    _disposeReplyPort(receiver);
    if (!_stopped && system.activeActors.contains(hostReplyRef)) {
      system.send(hostReplyRef, reply);
    }
  }

  void _scheduleFlush() {
    if (_stopped || _workerPort == null || _flushScheduled || _flushing) {
      return;
    }

    _flushScheduled = true;
    system.scheduler.schedule(Duration.zero, _flush);
  }

  void _spawnIsolate() {
    unawaited(
      Isolate.spawn<_WorkerInit<Msg>>(
        _isolateWorkerEntry<Msg>,
        _WorkerInit<Msg>(
          name: name,
          factory: factory,
          mainPort: _mainPort.sendPort,
        ),
        onError: _mainPort.sendPort,
        onExit: _mainPort.sendPort,
      ).then(_onIsolateSpawned, onError: _onIsolateSpawnFailed),
    );
  }

  void _terminateLocal() {
    if (_stopped) {
      return;
    }

    _stopped = true;
    _pending.clear();
    _closeAllReplyPorts();

    _workerPort?.send(const _ShutdownIsolate());
    _workerPort = null;

    _isolate?.kill(priority: Isolate.immediate);
    _isolate = null;

    _mainPort.close();
  }
}

final class _IsolateReady {
  final SendPort workerPort;

  _IsolateReady(this.workerPort);
}

final class _ProxyCrashSignal {
  final Object error;
  final StackTrace stackTrace;

  const _ProxyCrashSignal(this.error, this.stackTrace);
}

final class _RemoteEnvelope<Msg> {
  final Msg payload;
  final SendPort? replyPort;

  const _RemoteEnvelope(this.payload, [this.replyPort]);
}

final class _ShutdownIsolate {
  const _ShutdownIsolate();
}

final class _WorkerInit<Msg extends IMessageEnvelope> {
  final String name;
  final BehaviorFactory<Msg> factory;
  final SendPort mainPort;

  _WorkerInit({
    required this.name,
    required this.factory,
    required this.mainPort,
  });
}

final class _WorkerRuntime<Msg extends IMessageEnvelope> {
  final _WorkerInit<Msg> init;
  final ReceivePort _receivePort = ReceivePort();
  final ActorSystem _system = ActorSystem();

  late final ActorRef<Msg> _workerActor;
  bool _closed = false;

  _WorkerRuntime(this.init);

  void start() {
    _workerActor = _system.spawn<Msg>(init.name, init.factory);
    _spawnLifecycleWatcher();
    _receivePort.listen(_onControlMessage);
    init.mainPort.send(_IsolateReady(_receivePort.sendPort));
  }

  void _closeWorker() {
    if (_closed) {
      return;
    }

    _closed = true;
    _receivePort.close();
    Isolate.exit();
  }

  void _dispatchEnvelope(_RemoteEnvelope<Object?> envelope) {
    final payload = envelope.payload as Msg;
    final env = payload.getMessageEnvelope();
    final replyPort = envelope.replyPort;
    if (replyPort == null) {
      _system.send(_workerActor, payload);
      return;
    }

    final bridge = _spawnReplyBridge(replyPort);
    MessageEnvelopeUtils.rebindReplyTo(env, bridge);
    _system.send(_workerActor, payload);
  }

  void _onControlMessage(Object? raw) {
    if (_closed) {
      return;
    }

    if (raw is _ShutdownIsolate) {
      _system.stop(_workerActor);
      _closeWorker();
      return;
    }

    if (raw is _RemoteEnvelope) {
      _dispatchEnvelope(raw);
    }
  }

  Behavior<ActorTerminated<Msg>> _onWorkerTerminated(
    ActorTerminated<Msg> signal,
  ) {
    try {
      switch (signal.reason) {
        case Crashed(:final error, :final stackTrace):
          init.mainPort.send(_IsolateCrashed(error, stackTrace));

        case StoppedGracefully():
        case ForcefullyStopped():
          init.mainPort.send(const _IsolateCompleted());
      }
    } finally {
      _closeWorker();
    }

    return Behavior.stopped();
  }

  void _spawnLifecycleWatcher() {
    final watcher = _system.spawn<ActorTerminated<Msg>>(
      'LifecycleWatcher',
      (_) => Behavior<ActorTerminated<Msg>>(_onWorkerTerminated),
    );

    _system.watch(
      watcher: watcher,
      target: _workerActor,
      onTerminated: (signal) => signal,
    );
  }

  ActorRef<Object?> _spawnReplyBridge(SendPort replyPort) {
    return _system.spawn<Object?>(
      'ReplyBridge',
      (_) => Behavior<Object?>((reply) {
        replyPort.send(reply);
        return Behavior.stopped();
      }),
    );
  }
}

/// Convenience extension on [ActorSystem] for spawning actors backed by
/// dedicated physical background [Isolate]s.
extension IsolateActorExtension on ActorSystem {
  /// Spawns a root-level proxy actor named [name] on this [ActorSystem] that
  /// executes [factory] inside a dedicated physical worker [Isolate].
  ActorRef<Msg> spawnInIsolate<Msg extends IMessageEnvelope>(
    String name,
    BehaviorFactory<Msg> factory,
  ) {
    return _IsolateProxySession<Msg>(
      system: this,
      name: name,
      factory: factory,
    ).start();
  }
}
