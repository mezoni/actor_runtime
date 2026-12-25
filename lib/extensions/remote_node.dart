import 'dart:async';
import 'dart:collection';
import 'dart:convert';

import '../actors.dart';
import 'json_file_journal.dart';
import 'remote_transport.dart';

/// Callback signature for extracting an explicit `replyTo` [ActorRef] from an
/// outbound message [msg] of type [Msg].
///
/// Used by [ActorNode.remoteRef] when sending custom request-reply messages
/// that do not implement [RequestMessage] (or when overriding the default
/// `msg.replyTo` target). Returning `null` indicates a fire-and-forget message
/// that does not require a remote reply bridge.
typedef ReplyExtractor<Msg, ReplyMsg> = ActorRef<ReplyMsg>? Function(Msg msg);

/// Network boundary bridging a local [ActorSystem] with remote nodes over a
/// pluggable [RemoteTransport].
///
/// Bound to [system]'s lifecycle via an internal coordinator actor: calling
/// either [close] or `system.terminateAll()` cleanly stops all outbound proxies
/// and reply bridges, closes active sessions, and shuts down [transport].
class ActorNode {
  /// Local [ActorSystem] hosting exposed actors, outbound proxies, and
  /// temporary reply bridges managed by this node.
  final ActorSystem system;

  /// Codec registry used to serialize outbound messages and deserialize
  /// incoming transport frames.
  final JsonCodecRegistry registry;

  /// Pluggable transport driver used to accept inbound connections and open
  /// outbound sessions to remote endpoints.
  final RemoteTransport transport;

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
  void expose<Msg>(String path, ActorRef<Msg> actor) {
    _validateExposeRequest(path, actor);
    _registerExposedPath(path, actor);
  }

  /// Starts accepting inbound remote connections on [endpoint] via [transport]
  /// and routes incoming frames to local actors registered via [expose].
  Future<String> listen(String endpoint) async {
    _ensureOpen('ActorNode is already closed.');
    return transport.listen(
      endpoint,
      onSession: _registerInboundSession,
    );
  }

  /// Creates a transparent local proxy [ActorRef<Msg>] that forwards all sent
  /// messages over [transport] to the actor exposed at [remotePath] on
  /// [endpoint].
  ActorRef<Msg> remoteRef<Msg, ReplyMsg>(
    String endpoint,
    String remotePath, {
    ReplyExtractor<Msg, ReplyMsg>? extractReplyTo,
  }) {
    _ensureOpen('Cannot create remoteRef on a closed ActorNode.');

    final peer = _obtainPeer(endpoint);
    late final ActorRef<Object?> rawProxy;
    rawProxy = _spawnOwnedActor(
      'remote($remotePath@$endpoint)',
      (ctx) => Behavior<Object?>(
        (rawMsg) => _onProxyMessage<Msg, ReplyMsg>(
          rawProxy: rawProxy,
          peer: peer,
          remotePath: remotePath,
          rawMsg: rawMsg,
          extractReplyTo: extractReplyTo,
        ),
      ),
    );

    return ActorRef<Msg>.castFrom(rawProxy);
  }

  /// Removes [path] from the public remote registry.
  void unexpose(String path) {
    _exposedActors.remove(path);
  }

  ActorRef<Object?> _spawnNodeCoordinator() {
    return system.spawn<Object?>(
      'ActorNodeCoordinator',
      (_) => Behavior<Object?>(
        (_) => Behavior.ignored(),
        onStop: _onCoordinatorStopped,
      ),
    );
  }

  void _onCoordinatorStopped() {
    if (_terminateLocalState()) {
      unawaited(_closeNetworkResources());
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

  Future<void> _closeNetworkResources() async {
    await _closeAllPeers();
    await _closeAllInboundSessions();
    await transport.close();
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

  void _ensureOpen(String message) {
    if (_closed) {
      throw StateError(message);
    }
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
    if (!system.activeActors.contains(actor)) {
      throw StateError('Cannot expose terminated actor $actor at "$path".');
    }
  }

  void _registerExposedPath(String path, AnyActorRef actor) {
    _exposedActors[path] = actor;
    system.onTerminated(actor, (_, __) => unexpose(path));
  }

  void _forwardProxyError(
    ActorRef<Object?> rawProxy,
    Object err,
    StackTrace st,
  ) {
    if (system.activeActors.contains(rawProxy)) {
      system.send(rawProxy, _FailRemoteProxy(err, st));
    }
  }

  void _handleIncomingFrame(RemoteSession session, String raw) {
    if (_closed) {
      return;
    }

    try {
      final frame = (jsonDecode(raw) as Map).cast<String, dynamic>();
      final targetPath = frame['target'] as String;
      final messageMap = (frame['message'] as Map).cast<String, dynamic>();
      final replyPath = frame['replyPath'] as String?;

      final targetActor = _exposedActors[targetPath];
      if (targetActor == null) {
        system.log(
          '[RemoteDeadLetter] No local actor exposed at "$targetPath".',
        );
        return;
      }

      final decodedMessage = _prepareInboundMessage(
        session,
        messageMap: messageMap,
        replyPath: replyPath,
        targetActor: targetActor,
      );
      system.send(targetActor, decodedMessage);
    } catch (e, st) {
      system.log('[RemoteError] Failed to dispatch incoming frame: $e\n$st');
    }
  }

  Object? _prepareInboundMessage(
    RemoteSession session, {
    required Map<String, dynamic> messageMap,
    required String? replyPath,
    required AnyActorRef targetActor,
  }) {
    final decoded = registry.decode(messageMap);
    if (replyPath != null && decoded is RequestMessage) {
      final replyBridge = _spawnInboundReplyBridge(
        session,
        replyPath: replyPath,
        targetActor: targetActor,
      );
      return decoded.withReplyTo(replyBridge);
    }
    return decoded;
  }

  _OutboundPeer _obtainPeer(String endpoint) {
    return _peers.putIfAbsent(
      endpoint,
      () => _OutboundPeer(
        endpoint,
        transport: transport,
        onMessage: _handleIncomingFrame,
        onDisconnected: _removePeer,
      ),
    );
  }

  Behavior<Object?> _onInboundBridgeMessage({
    required RemoteSession session,
    required String replyPath,
    required Object? replyPayload,
  }) {
    if (replyPayload is _InboundTargetTerminated) {
      return Behavior.stopped();
    }

    _sendInboundReplyFrame(session, replyPath, replyPayload);
    return Behavior.stopped();
  }

  void _sendInboundReplyFrame(
    RemoteSession session,
    String replyPath,
    Object? replyPayload,
  ) {
    if (_closed || !session.isOpen) {
      return;
    }

    final replyFrame = <String, dynamic>{
      'target': replyPath,
      'message': registry.encode(replyPayload),
    };
    session.send(jsonEncode(replyFrame));
  }

  Behavior<Object?> _onOutboundBridgeMessage<ReplyMsg>({
    required ActorContext<Object?> bCtx,
    required ActorRef<ReplyMsg> localReplyRef,
    required Object? incoming,
  }) {
    if (incoming is _LocalReplyTerminated) {
      return Behavior.stopped();
    }

    bCtx.send(localReplyRef, incoming as ReplyMsg);
    return Behavior.stopped();
  }

  Behavior<Object?> _onProxyMessage<Msg, ReplyMsg>({
    required ActorRef<Object?> rawProxy,
    required _OutboundPeer peer,
    required String remotePath,
    required Object? rawMsg,
    required ReplyExtractor<Msg, ReplyMsg>? extractReplyTo,
  }) {
    if (rawMsg is _FailRemoteProxy) {
      Error.throwWithStackTrace(rawMsg.error, rawMsg.stackTrace);
    }

    final msg = rawMsg as Msg;
    final localReplyRef = _resolveReplyRef<Msg, ReplyMsg>(msg, extractReplyTo);
    final replyPath = localReplyRef != null
        ? _registerOutboundReplyBridge<ReplyMsg>(localReplyRef)
        : null;

    final envelope = <String, dynamic>{
      'target': remotePath,
      'message': registry.encode(msg),
      if (replyPath != null) 'replyPath': replyPath,
    };

    peer.send(
      jsonEncode(envelope),
      onError: (err, st) => _forwardProxyError(rawProxy, err, st),
    );

    return Behavior.same();
  }

  void _registerInboundSession(RemoteSession session) {
    if (_closed) {
      unawaited(session.close());
      return;
    }

    _inboundSessions.add(session);
    session.attach(
      onFrame: _handleIncomingFrame,
      onClosed: () => _unregisterInboundSession(session),
      onError: (_, __) => _unregisterInboundSession(session),
    );
  }

  String _registerOutboundReplyBridge<ReplyMsg>(
    ActorRef<ReplyMsg> localReplyRef,
  ) {
    final replyPath = '_reply_${++_replyCounter}';
    final bridge = _spawnOwnedActor(
      'RemoteReplyBridge#$replyPath',
      (bCtx) {
        bCtx.watch<ReplyMsg>(
          target: localReplyRef,
          onTerminated: (_) => const _LocalReplyTerminated(),
        );

        return Behavior<Object?>(
          (incoming) => _onOutboundBridgeMessage<ReplyMsg>(
            bCtx: bCtx,
            localReplyRef: localReplyRef,
            incoming: incoming,
          ),
        );
      },
      onTerminated: () => unexpose(replyPath),
    );

    _exposedActors[replyPath] = bridge;
    return replyPath;
  }

  void _removePeer(String endpoint) {
    _peers.remove(endpoint);
  }

  ActorRef<ReplyMsg>? _resolveReplyRef<Msg, ReplyMsg>(
    Msg msg,
    ReplyExtractor<Msg, ReplyMsg>? extractReplyTo,
  ) {
    if (extractReplyTo != null) {
      return extractReplyTo(msg);
    }

    if (msg is RequestMessage) {
      final rawReply = msg.replyTo;
      if (rawReply != null) {
        return rawReply.castTo<ReplyMsg>();
      }
    }

    return null;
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
          onTerminated: (_) => const _InboundTargetTerminated(),
        );

        return Behavior<Object?>(
          (replyPayload) => _onInboundBridgeMessage(
            session: session,
            replyPath: replyPath,
            replyPayload: replyPayload,
          ),
        );
      },
    );
  }

  void _unregisterInboundSession(RemoteSession session) {
    _inboundSessions.remove(session);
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

  final ListQueue<String> _pendingFrames = ListQueue<String>();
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
    String encodedFrame, {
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
            (session) => _onConnected(session, onError),
            onError: (Object err, StackTrace st) =>
                _onConnectFailed(err, st, onError),
          ),
    );
  }

  void _resetSession() {
    _session = null;
    onDisconnected(endpoint);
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
      onError: (err, st) => _handleSessionError(err, st, onError),
    );

    _flushPendingFrames(session);
  }

  void _flushPendingFrames(RemoteSession session) {
    while (_pendingFrames.isNotEmpty) {
      session.send(_pendingFrames.removeFirst());
    }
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
}
