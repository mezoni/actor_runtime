import 'dart:async';

import '../actors.dart';
import '../src/isolated_actor/lifecycle_monitor.dart';
import '../src/isolated_actor/worker_adapters.dart';
import '../src/isolated_actor/worker_launcher.dart';

export '../src/isolated_actor/channel_frame.dart';
export '../src/isolated_actor/duplex_channel.dart';
export '../src/isolated_actor/lifecycle_monitor.dart' show WorkerPhase;
export '../src/isolated_actor/worker_adapters.dart'
    show HostAdapter, IsolatedEntryPoint, WorkerAdapter, WorkerEnvironment;

/// Platform-agnostic extension on [ActorSystem] for spawning actors inside
/// any isolated execution environment driven by a [HostAdapter]
/// (e.g., Dart VM `Isolate`, browser `WebWorker`, or in-memory test adapters).
extension IsolatedActorExtension on ActorSystem {
  /// Spawns a root-level proxy actor named [name] on this [ActorSystem] that
  /// executes [factory] inside an isolated environment driven by [adapter].
  ActorRef<Msg> spawnIsolated<Msg extends IMessageEnvelope>(
    String name,
    BehaviorFactory<Msg> factory, {
    required HostAdapter adapter,
  }) {
    return _IsolatedActorProxySession<Msg>(
      system: this,
      name: name,
      factory: factory,
      adapter: adapter,
    ).start();
  }
}

final class _ActorEnvelopePacket {
  final int? correlationId;
  final Object? payload;

  const _ActorEnvelopePacket({
    required this.correlationId,
    required this.payload,
  });
}

final class _ActorReplyPacket {
  final int correlationId;
  final Object? response;

  const _ActorReplyPacket({
    required this.correlationId,
    required this.response,
  });
}

final class _RemoteWorkerCrashed {
  final Object error;
  final StackTrace stackTrace;

  const _RemoteWorkerCrashed(this.error, this.stackTrace);
}

final class _RemoteWorkerStopped {
  const _RemoteWorkerStopped();
}

final class _IsolatedActorProxySession<Msg extends IMessageEnvelope>
    implements LifecycleObserver {
  final ActorSystem system;
  final String name;
  final BehaviorFactory<Msg> factory;
  final HostAdapter adapter;

  final Map<int, AnyActorRef> _pendingReplies = <int, AnyActorRef>{};
  int _nextCorrelationId = 0;

  late final ActorRef<Object?> _proxyRef;
  late final LaunchedWorker _worker;
  bool _closed = false;

  _IsolatedActorProxySession({
    required this.system,
    required this.name,
    required this.factory,
    required this.adapter,
  });

  ActorRef<Msg> start() {
    _proxyRef = system.spawn<Object?>(name, _buildProxyBehavior);
    _worker = WorkerLauncher(adapter).launch<BehaviorFactory<Msg>>(
      entryPoint: _isolatedActorEntry<Msg>,
      init: factory,
      observer: this,
    );
    return ActorRef<Msg>.castFrom(_proxyRef);
  }

  Behavior<Object?> _buildProxyBehavior(ActorContext<Object?> ctx) {
    return Behavior<Object?>(
      _onProxyMessage,
      onStop: _onProxyStopped,
    );
  }

  Behavior<Object?> _onProxyMessage(Object? rawMsg) {
    if (rawMsg is _RemoteWorkerCrashed) {
      Error.throwWithStackTrace(rawMsg.error, rawMsg.stackTrace);
    }
    if (rawMsg is _RemoteWorkerStopped) {
      return Behavior.stopped();
    }

    _forwardOutboundMessage(rawMsg as Msg);
    return Behavior.same();
  }

  void _forwardOutboundMessage(Msg msg) {
    final contract = MessageEnvelopeUtils.getContract(msg);
    switch (contract) {
      case MessagingContract.withReply:
        final correlationId = _registerPendingReply(
          MessageEnvelopeUtils.getReplyTo(msg),
        );
        _worker.send(
          _ActorEnvelopePacket(correlationId: correlationId, payload: msg),
        );
      case MessagingContract.noReply:
        _worker.send(
          _ActorEnvelopePacket(correlationId: null, payload: msg),
        );
      case MessagingContract.unbound:
        throw StateError('Message ${msg.runtimeType} has unbound contract.');
    }
  }

  int _registerPendingReply(AnyActorRef replyTo) {
    final correlationId = ++_nextCorrelationId;
    _pendingReplies[correlationId] = replyTo;
    system.onTerminated(
      replyTo,
      (_, __) => _removePendingReply(correlationId),
    );
    return correlationId;
  }

  void _removePendingReply(int correlationId) {
    _pendingReplies.remove(correlationId);
  }

  void _onProxyStopped() {
    if (_closed) {
      return;
    }
    _closed = true;
    _pendingReplies.clear();
    unawaited(_worker.stop());
  }

  @override
  void onStarted() {}

  @override
  void onData(Object? payload) {
    if (_closed || payload is! _ActorReplyPacket) {
      return;
    }

    final target = _pendingReplies.remove(payload.correlationId);
    if (target != null && system.activeActors.contains(target)) {
      system.send(target, payload.response);
    }
  }

  @override
  void onStopped() {
    if (_closed) {
      return;
    }
    _closed = true;
    _pendingReplies.clear();
    if (system.activeActors.contains(_proxyRef)) {
      system.send(_proxyRef, const _RemoteWorkerStopped());
    }
  }

  @override
  void onCrashed(Object error, StackTrace stackTrace) {
    if (_closed) {
      return;
    }
    _closed = true;
    _pendingReplies.clear();
    if (system.activeActors.contains(_proxyRef)) {
      system.send(_proxyRef, _RemoteWorkerCrashed(error, stackTrace));
    }
  }
}

void _isolatedActorEntry<Msg extends IMessageEnvelope>(
  WorkerEnvironment env,
  BehaviorFactory<Msg> factory,
) {
  final workerSystem = ActorSystem();
  final actorRef = workerSystem.spawn<Msg>('worker', factory);

  workerSystem.onTerminated(
    actorRef,
    (_, reason) => _onWorkerActorTerminated(env, workerSystem, reason),
  );

  env.onStop(() => _onHostRequestedStop(workerSystem));
  env.onData(
    (payload) => _onInboundPacket<Msg>(env, workerSystem, actorRef, payload),
  );

  env.notifyStarted();
}

void _onInboundPacket<Msg extends IMessageEnvelope>(
  WorkerEnvironment env,
  ActorSystem workerSystem,
  ActorRef<Msg> actorRef,
  Object? rawPacket,
) {
  if (rawPacket is! _ActorEnvelopePacket) {
    return;
  }

  final msg = rawPacket.payload as Msg;
  final correlationId = rawPacket.correlationId;

  if (correlationId != null) {
    final replyBridge = _spawnReplyBridge(env, workerSystem, correlationId);
    MessageEnvelopeUtils.rebindReplyTo(msg, replyBridge);
  }

  workerSystem.send(actorRef, msg);
}

ActorRef<Object?> _spawnReplyBridge(
  WorkerEnvironment env,
  ActorSystem workerSystem,
  int correlationId,
) {
  return workerSystem.spawn<Object?>(
    'ReplyBridge#$correlationId',
    (_) => Behavior<Object?>((response) {
      env.sendData(
        _ActorReplyPacket(correlationId: correlationId, response: response),
      );
      return Behavior.stopped();
    }),
  );
}

void _onWorkerActorTerminated(
  WorkerEnvironment env,
  ActorSystem workerSystem,
  TerminationReason reason,
) {
  workerSystem.terminateAll();
  switch (reason) {
    case Crashed(:final error, :final stackTrace):
      unawaited(env.failWithCrash(error, stackTrace));
    case StoppedGracefully():
    case ForcefullyStopped():
      unawaited(env.finishGracefully());
  }
}

void _onHostRequestedStop(ActorSystem workerSystem) {
  workerSystem.terminateAll();
}
