import 'dart:async';
import 'dart:collection';
import 'dart:convert';

import '../../../actors.dart';
import '../../../extensions/type_registry.dart';
import 'remote_transport.dart';

/// Network boundary bridging a local [ActorSystem] with remote nodes over a
/// pluggable [RemoteTransport].
///
/// Bound to [system]'s lifecycle via an internal coordinator actor: calling
/// either [close] or `system.terminateAll()` cleanly stops all outbound proxies
/// and reply bridges, closes active sessions, and shuts down [transport].
class ActorNode {
  /// Local [ActorSystem] hosting published actors, outbound proxies, and
  /// temporary reply bridges managed by this node.
  final ActorSystem system;

  /// Type registry used to convert outbound messages into JSON-compatible
  /// maps and restore typed messages from incoming payloads.
  final TypeRegistry registry;

  /// Pluggable transport driver used to accept inbound connections and open
  /// outbound sessions to remote endpoints.
  final RemoteTransport transport;

  /// Codec used to encode outbound frames and decode incoming frames.
  final Codec<Object?, Object?> codec;

  final Map<String, AnyActorRef> _exposedActors = {};

  final Map<String, _OutboundPeer> _peers = {};

  final Set<RemoteSession> _inboundSessions = {};

  final Set<AnyActorRef> _ownedActors = {};

  late final ActorRef<Object?> _nodeActor;

  int _replyCounter = 0;
  bool _closed = false;

  /// Creates an [ActorNode] bound to [system], [registry], and [transport].
  ActorNode({
    required this.system,
    required this.registry,
    required this.transport,
    required this.codec,
  }) {
    _nodeActor = _spawnNodeCoordinator();
  }

  /// Gracefully shuts down this node by stopping its internal coordinator
  /// actor, stopping all outbound proxies and reply bridges, closing open
  /// sessions, and shutting down [transport].
  ///
  /// Idempotent: calling [close] more than once returns immediately.
  Future<void> close() async {
    if (!_terminateLocalState()) {
      return;
    }

    system.stop(_nodeActor);
    await _closeNetworkResources();
  }

  /// Publishes a local [actor] under [path] so remote nodes can send messages
  /// to it via [remoteRef].
  ///
  /// Automatically unregisters [path] when [actor] terminates on [system].
  /// Throws a [StateError] if this node is already closed or if [path] is
  /// already registered, and an [ArgumentError] if [path] is empty or [actor]
  /// does not belong to [system].
  void expose<Msg>(String path, ActorRef<Msg> actor) {
    _validateExposeRequest(path, actor);
    _registerExposedPath(path, actor);
  }

  /// Starts accepting inbound remote connections on [endpoint] via [transport]
  /// and routes incoming frames to local actors registered via [expose].
  ///
  /// Completes with the resolved bound endpoint address (useful when binding
  /// to ephemeral ports such as `'127.0.0.1:0'`). Throws a [StateError] if
  /// this node is already closed.
  Future<String> listen(String endpoint) async {
    _ensureOpen('ActorNode is already closed.');
    return transport.listen(
      endpoint,
      onSession: _registerInboundSession,
    );
  }

  /// Creates a typed proxy [ActorRef] addressing the actor published under
  /// [remotePath] at [endpoint].
  ///
  /// The returned reference is location-transparent and supports standard
  /// `send`, `ask`, and `askAsync` operations over [transport], encoding
  /// outbound messages via [registry] and automatically wiring ephemeral reply
  /// bridges for ask requests.
  ///
  /// Throws a [StateError] if this node is already closed, or an
  /// [ArgumentError] if [endpoint] or [remotePath] is empty.
  ActorRef<Msg> remoteRef<Msg>(
    String endpoint,
    String remotePath,
  ) {
    _ensureOpen('Cannot create remoteRef on a closed ActorNode.');
    final peer = _obtainPeer(endpoint);
    late final ActorRef<Object?> rawProxy;
    rawProxy = _spawnOwnedActor(
      'remote($remotePath@$endpoint)',
      (ctx) {
        return Behavior<Object?>(
          (rawMsg) {
            return _onProxyMessage<Msg>(
              ctx: ctx,
              rawProxy: rawProxy,
              peer: peer,
              remotePath: remotePath,
              rawMsg: rawMsg,
            );
          },
        );
      },
    );

    return ActorRef<Msg>.castFrom(rawProxy);
  }

  /// Unpublishes the local actor registered under [path] so subsequent inbound
  /// messages targeting [path] are no longer routed to it.
  ///
  /// Does nothing if [path] is not currently registered.
  void unexpose(String path) {
    _exposedActors.remove(path);
  }

  Future<void> _closeAllInboundSessions() async {
    if (_inboundSessions.isEmpty) {
      return;
    }

    final snapshot = _inboundSessions.toList(growable: false);
    _inboundSessions.clear();
    for (var i = 0; i < snapshot.length; i++) {
      await snapshot[i].close();
    }
  }

  Future<void> _closeAllPeers() async {
    if (_peers.isEmpty) {
      return;
    }

    final snapshot = _peers.values.toList(growable: false);
    _peers.clear();
    for (var i = 0; i < snapshot.length; i++) {
      await snapshot[i].close();
    }
  }

  Future<void> _closeNetworkResources() async {
    await _closeAllPeers();
    await _closeAllInboundSessions();
    await transport.close();
  }

  void _ensureOpen(String message) {
    if (_closed) {
      throw StateError(message);
    }
  }

  void _forwardProxyError(
    ActorRef<Object?> rawProxy,
    Object err,
    StackTrace st,
  ) {
    if (system.isAlive(rawProxy)) {
      system.send(rawProxy, _FailRemoteProxy(err, st));
    }
  }

  void _handleIncomingFrame(RemoteSession session, Object? raw) {
    if (_closed) {
      return;
    }

    try {
      final decoded = codec.decode(raw);
      if (decoded is! Map) {
        throw FormatException('Expected Map frame, got ${decoded.runtimeType}');
      }

      final frame = decoded.cast<String, Object?>();
      final targetPath = frame['target'] as String;
      final messageMap = (frame['message'] as Map).cast<String, Object?>();
      final replyPath = frame['replyPath'] as String?;
      final targetActor = _exposedActors[targetPath];
      if (targetActor == null) {
        system.logger.logInfo(
          'RemoteNode',
          'No local actor exposed at "$targetPath".',
          tag: 'RemoteDeadLetter',
        );

        return;
      }

      final decodedMessage = _prepareInboundMessage(
        session,
        messageMap: messageMap,
        replyPath: replyPath,
        targetActor: targetActor,
      );

      if (decodedMessage is Envelope) {
        system.sendEnvelope(targetActor, decodedMessage);
      } else {
        system.send(targetActor, decodedMessage);
      }
    } catch (e, s) {
      system.logger.logError(
        'RemoteNode',
        'Failed to dispatch incoming frame: $e',
        tag: 'RemoteError',
        error: e,
        stackTrace: s,
      );
    }
  }

  _OutboundPeer _obtainPeer(String endpoint) {
    return _peers.putIfAbsent(
      endpoint,
      () {
        return _OutboundPeer(
          endpoint,
          transport: transport,
          onMessage: _handleIncomingFrame,
          onDisconnected: _removePeer,
        );
      },
    );
  }

  void _onCoordinatorStopped() {
    if (_terminateLocalState()) {
      unawaited(_closeNetworkResources());
    }
  }

  Behavior<Object?> _onInboundBridgeMessage({
    required RemoteSession session,
    required String replyPath,
    required Object? replyPayload,
  }) {
    if (replyPayload is _InboundTargetTerminated) {
      return Behavior.stopped();
    }

    if (replyPayload is! AskReply) {
      throw StateError(
        'InboundReplyBridge received unexpected payload of type ${replyPayload.runtimeType}.',
      );
    }

    _sendInboundReplyFrame(session, replyPath, replyPayload);
    return Behavior.stopped();
  }

  Behavior<Object?> _onOutboundBridgeMessage({
    required ActorContext<Object?> bCtx,
    required Envelope requestEnvelope,
    required AnyActorRef localReplyRef,
    required Object? incoming,
  }) {
    if (incoming is _LocalReplyTerminated) {
      return Behavior.stopped();
    }

    if (incoming is! AskReply) {
      throw StateError(
        'RemoteReplyBridge received unexpected payload of type ${incoming.runtimeType}.',
      );
    }

    EnvelopeAccessor.setResponse(requestEnvelope, incoming);
    bCtx.system.sendEnvelope(localReplyRef, requestEnvelope);
    return Behavior.stopped();
  }

  Behavior<Object?> _onProxyMessage<Msg>({
    required ActorContext<Object?> ctx,
    required ActorRef<Object?> rawProxy,
    required _OutboundPeer peer,
    required String remotePath,
    required Object? rawMsg,
  }) {
    if (rawMsg is _FailRemoteProxy) {
      Error.throwWithStackTrace(rawMsg.error, rawMsg.stackTrace);
    }

    final msg = rawMsg as Msg;
    final incomingEnvelope = ctx.envelope;
    final localReplyRef = EnvelopeAccessor.getSender(incomingEnvelope);
    final replyPath = localReplyRef != null
        ? _registerOutboundReplyBridge(incomingEnvelope, localReplyRef)
        : null;

    final envelope = <String, Object?>{
      'target': remotePath,
      'message': registry.encode(msg),
      if (replyPath != null) 'replyPath': replyPath,
    };

    peer.send(
      codec.encode(envelope),
      onError: (err, st) {
        _forwardProxyError(rawProxy, err, st);
      },
    );

    return Behavior.same();
  }

  String _registerOutboundReplyBridge(
    Envelope requestEnvelope,
    AnyActorRef localReplyRef,
  ) {
    final replyPath = '_reply_${++_replyCounter}';
    final bridge = _spawnOwnedActor(
      'RemoteReplyBridge#$replyPath',
      (bCtx) {
        bCtx.watch(
          target: localReplyRef,
          onTerminated: (_) {
            return const _LocalReplyTerminated();
          },
        );

        return Behavior<Object?>(
          (incoming) {
            return _onOutboundBridgeMessage(
              bCtx: bCtx,
              requestEnvelope: requestEnvelope,
              localReplyRef: localReplyRef,
              incoming: incoming,
            );
          },
        );
      },
      onTerminated: () {
        unexpose(replyPath);
      },
    );

    _exposedActors[replyPath] = bridge;
    return replyPath;
  }

  Object? _prepareInboundMessage(
    RemoteSession session, {
    required Map<String, Object?> messageMap,
    required String? replyPath,
    required AnyActorRef targetActor,
  }) {
    final decoded = registry.decode(messageMap);
    if (replyPath != null) {
      final replyBridge = _spawnInboundReplyBridge(
        session,
        replyPath: replyPath,
        targetActor: targetActor,
      );
      return Envelope(
        payload: decoded,
        sender: replyBridge,
      );
    }
    return decoded;
  }

  void _registerExposedPath(String path, AnyActorRef actor) {
    _exposedActors[path] = actor;
    system.onTerminated(actor, (_, __) {
      unexpose(path);
    });
  }

  void _registerInboundSession(RemoteSession session) {
    if (_closed) {
      unawaited(session.close());
      return;
    }

    _inboundSessions.add(session);
    session.attach(
      onFrame: _handleIncomingFrame,
      onClosed: () {
        _unregisterInboundSession(session);
      },
      onError: (_, __) {
        _unregisterInboundSession(session);
      },
    );
  }

  void _removePeer(String endpoint) {
    _peers.remove(endpoint);
  }

  void _sendInboundReplyFrame(
    RemoteSession session,
    String replyPath,
    Object? replyPayload,
  ) {
    if (_closed || !session.isOpen) {
      return;
    }

    final message = registry.encode(replyPayload);
    final replyFrame = <String, Object?>{
      'target': replyPath,
      'message': message,
    };

    final frame = codec.encode(replyFrame);
    session.send(frame);
  }

  ActorRef<Object?> _spawnInboundReplyBridge(
    RemoteSession session, {
    required String replyPath,
    required AnyActorRef targetActor,
  }) {
    return _spawnOwnedActor(
      'InboundReplyBridge#$replyPath',
      (ctx) {
        ctx.watch<Object?>(
          target: targetActor.castTo<Object?>(),
          onTerminated: (_) {
            return const _InboundTargetTerminated();
          },
        );

        return Behavior<Object?>(
          (replyPayload) {
            return _onInboundBridgeMessage(
              session: session,
              replyPath: replyPath,
              replyPayload: replyPayload,
            );
          },
        );
      },
    );
  }

  ActorRef<Object?> _spawnNodeCoordinator() {
    return system.spawn<Object?>(
      'ActorNodeCoordinator',
      (ctx) {
        ctx.onStop(_onCoordinatorStopped);
        return Behavior<Object?>((_) {
          return Behavior.ignored();
        });
      },
    );
  }

  ActorRef<Object?> _spawnOwnedActor(
    String name,
    BehaviorFactory<Object?> factory, {
    void Function()? onTerminated,
  }) {
    final ref = system.spawn<Object?>(name, factory);
    _ownedActors.add(ref);
    system.onTerminated(ref, (_, __) {
      _ownedActors.remove(ref);
      onTerminated?.call();
    });
    return ref;
  }

  void _stopOwnedActors() {
    if (_ownedActors.isEmpty) {
      return;
    }

    final snapshot = _ownedActors.toList(growable: false);
    _ownedActors.clear();
    for (var i = 0; i < snapshot.length; i++) {
      system.stop(snapshot[i]);
    }
  }

  bool _terminateLocalState() {
    if (_closed) {
      return false;
    }

    _closed = true;
    _exposedActors.clear();
    _stopOwnedActors();
    return true;
  }

  void _unregisterInboundSession(RemoteSession session) {
    _inboundSessions.remove(session);
  }

  void _validateExposeRequest(String path, AnyActorRef actor) {
    _ensureOpen('Cannot expose "$path" on a closed ActorNode.');
    if (path.trim().isEmpty) {
      throw ArgumentError.value(path, 'path', 'Must not be empty.');
    }
    if (_exposedActors.containsKey(path)) {
      throw ArgumentError.value(
        path,
        'path',
        'An actor is already exposed at "$path".',
      );
    }
    if (!system.isAlive(actor)) {
      throw StateError('Cannot expose terminated actor $actor at "$path".');
    }
  }
}

final class _FailRemoteProxy {
  final Object error;
  final StackTrace stackTrace;

  const _FailRemoteProxy(this.error, this.stackTrace);
}

final class _InboundTargetTerminated {
  const _InboundTargetTerminated();
}

final class _LocalReplyTerminated {
  const _LocalReplyTerminated();
}

class _OutboundPeer {
  final String endpoint;
  final RemoteTransport transport;
  final RemoteFrameHandler onMessage;
  final void Function(String endpoint) onDisconnected;

  final ListQueue<Object?> _pendingFrames = ListQueue();
  RemoteSession? _session;
  bool _connecting = false;
  bool _closed = false;

  _OutboundPeer(
    this.endpoint, {
    required this.transport,
    required this.onMessage,
    required this.onDisconnected,
  });

  Future<void> close() async {
    _closed = true;
    _pendingFrames.clear();
    final session = _session;
    _session = null;
    await session?.close();
  }

  void send(
    Object? encodedFrame, {
    required void Function(Object error, StackTrace stackTrace) onError,
  }) {
    if (_closed) {
      onError(
        StateError('Connection to $endpoint is closed'),
        StackTrace.current,
      );
      return;
    }

    final session = _session;
    if (session != null && session.isOpen) {
      session.send(encodedFrame);
      return;
    }

    _pendingFrames.addLast(encodedFrame);
    if (!_connecting) {
      _connect(onError);
    }
  }

  void _connect(
    void Function(Object error, StackTrace stackTrace) onError,
  ) {
    _connecting = true;
    unawaited(
      transport.connect(endpoint).then(
        (session) {
          _onConnected(session, onError);
        },
        onError: (Object err, StackTrace st) {
          _onConnectFailed(err, st, onError);
        },
      ),
    );
  }

  void _flushPendingFrames(RemoteSession session) {
    while (_pendingFrames.isNotEmpty) {
      session.send(_pendingFrames.removeFirst());
    }
  }

  void _handleSessionError(
    Object err,
    StackTrace st,
    void Function(Object error, StackTrace stackTrace) onError,
  ) {
    _resetSession();
    onError(err, st);
  }

  void _onConnected(
    RemoteSession session,
    void Function(Object error, StackTrace stackTrace) onError,
  ) {
    if (_closed) {
      unawaited(session.close());
      return;
    }

    _connecting = false;
    _session = session;
    session.attach(
      onFrame: onMessage,
      onClosed: _resetSession,
      onError: (err, st) {
        _handleSessionError(err, st, onError);
      },
    );

    _flushPendingFrames(session);
  }

  void _onConnectFailed(
    Object err,
    StackTrace st,
    void Function(Object error, StackTrace stackTrace) onError,
  ) {
    _connecting = false;
    _pendingFrames.clear();
    _resetSession();
    onError(err, st);
  }

  void _resetSession() {
    _session = null;
    onDisconnected(endpoint);
  }
}
