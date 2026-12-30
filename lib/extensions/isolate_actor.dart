import 'dart:async';
import 'dart:collection';
import 'dart:isolate';

import '../actors.dart';

void _isolateWorkerEntry<Msg extends IMessageEnvelope>(_WorkerInit<Msg> init) {
  _WorkerRuntime<Msg>(init).start();
}

/// Exception thrown or delivered as a crash reason when a background worker
/// [Isolate] encounters an unhandled error or exits unexpectedly.
///
/// Because arbitrary error objects thrown inside a worker isolate may not be
/// transferable across isolate boundaries, failures are captured and marshaled
/// back to the host isolate as a serializable [RemoteError] carrying [message]
/// and [stackTrace].
final class RemoteError implements Exception {
  /// Human-readable description of the unhandled exception or unexpected exit
  /// captured in the worker isolate.
  final String message;

  /// Stack trace recorded inside the worker isolate when the failure occurred,
  /// or [StackTrace.empty] if none was captured.
  final StackTrace stackTrace;

  /// Creates a [RemoteError] from a captured error [message] and an optional
  /// serialized [stackTraceString].
  ///
  /// - [message]: Description of the failure captured in the worker isolate.
  /// - [stackTraceString]: Raw stack trace text from the worker isolate; parsed
  ///   via `StackTrace.fromString` when non-empty, or defaulted to
  ///   [StackTrace.empty].
  RemoteError(this.message, [String stackTraceString = ''])
      : stackTrace = stackTraceString.isEmpty
            ? StackTrace.empty
            : StackTrace.fromString(stackTraceString);

  @override
  String toString() {
    return 'RemoteError: $message';
  }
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

  void _enqueueEnvelope(_RemoteEnvelope<Msg> envelope) {
    if (_stopped) {
      return;
    }

    _pending.addLast(envelope);
    _scheduleFlush();
  }

  void _failProxy(Object error, StackTrace stackTrace) {
    _terminateLocal();
    if (system.isAlive(_rawProxyRef)) {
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

      case _IsolateSend(:final target, :final payload):
        if (payload is AnyMessageEnvelope) {
          final hostCorrelationId =
              MessageEnvelopeUtils.getHostCorrelationId(payload);
          MessageEnvelopeUtils.setHostCorrelationId(payload, null);
          MessageEnvelopeUtils.setCorrelationId(payload, hostCorrelationId);
        }

        if (system.activeActors.contains(target)) {
          system.send(target, payload);
        }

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
    if (MessageEnvelopeUtils.getContract(env) == MessagingContract.unbound) {
      throw StateError(
        'Message ${msg.runtimeType} has unbound contract.',
      );
    }

    _enqueueEnvelope(_RemoteEnvelope<Msg>(msg));
    return Behavior.same();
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

final class _IsolateSend {
  final AnyActorRef target;
  final Object? payload;

  _IsolateSend(this.target, this.payload);
}

final class _ProxyCrashSignal {
  final Object error;
  final StackTrace stackTrace;

  const _ProxyCrashSignal(this.error, this.stackTrace);
}

final class _RemoteEnvelope<Msg> {
  final Msg payload;

  _RemoteEnvelope(this.payload);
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
    if (MessageEnvelopeUtils.getContract(env) != MessagingContract.withReply) {
      _system.send(_workerActor, payload);
      return;
    }

    final hostReplyTo = MessageEnvelopeUtils.getReplyTo(env);
    final hostCorrelationId = MessageEnvelopeUtils.getCorrelationId(env);
    final bridge = _spawnReplyBridge(hostReplyTo);
    MessageEnvelopeUtils.rebindReplyTo(env, bridge);
    MessageEnvelopeUtils.setHostCorrelationId(env, hostCorrelationId);
    MessageEnvelopeUtils.setCorrelationId(env, null);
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
      (_) {
        return Behavior<ActorTerminated<Msg>>(_onWorkerTerminated);
      },
    );

    _system.watch(
      watcher: watcher,
      target: _workerActor,
      onTerminated: (signal) {
        return signal;
      },
    );
  }

  ActorRef<Object?> _spawnReplyBridge(AnyActorRef hostReplyTo) {
    return _system.spawn<Object?>(
      'ReplyBridge',
      (_) {
        return Behavior<Object?>((reply) {
          init.mainPort.send(_IsolateSend(hostReplyTo, reply));
          return Behavior.stopped();
        });
      },
    );
  }
}

/// Convenience extension on [ActorSystem] for spawning actors inside a
/// dedicated background [Isolate].
extension IsolateActorExtension on ActorSystem {
  /// Spawns an actor created by [factory] inside a dedicated background
  /// [Isolate] and returns a proxy [ActorRef] bound to it.
  ///
  /// Under the hood, an isolated [ActorSystem] is bootstrapped inside the
  /// worker [Isolate] to host the actor. The spawned actor operates with full
  /// actor capabilities—maintaining state across messages and spawning its own
  /// child actors within that isolate—without blocking the host event loop.
  ///
  /// - **Bidirectional bridge:** Messages and replies (`send`, `ask`,
  ///   `askAsync`) are routed transparently in both directions across the
  ///   isolate boundary via a lightweight proxy.
  /// - **Unified lifecycle:** Stopping the returned [ActorRef] via `stop` (or
  ///   terminating the host [ActorSystem]) shuts down the remote actor and
  ///   tears down the background [Isolate]; if the remote actor or isolate
  ///   crashes, the proxy fails with a [RemoteError].
  ///
  /// - [name]: A unique name identifying the actor in both the host proxy and
  ///   the isolated [ActorSystem].
  /// - [factory]: A top-level or static [BehaviorFactory] that initializes the
  ///   actor inside the background [Isolate] (must be sendable across
  ///   isolates).
  ///
  /// Returns an [ActorRef] for communicating with and managing the
  /// isolate-hosted actor.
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
