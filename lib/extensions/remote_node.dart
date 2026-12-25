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
/// An [ActorNode] serves two complementary roles:
/// 1. **Server / Host:** Binds a network endpoint via [listen] and publishes
///    local actors under named string paths via [expose] so remote nodes can
///    address them.
/// 2. **Client:** Creates transparent local proxy [ActorRef]s via [remoteRef]
///    that serialize outbound messages using [registry], transmit them over
///    [transport], and route request-reply responses back to local callers.
///
/// Call [close] during shutdown to stop all active proxies and reply bridges,
/// close open sessions, and release underlying [transport] resources.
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
  final Set<AnyActorRef> _activeReplyBridges = {};
  final Set<AnyActorRef> _activeProxies = {};

  int _replyCounter = 0;
  bool _closed = false;

  ActorNode({
    required this.system,
    required this.registry,
    required this.transport,
  });

  /// Gracefully shuts down this node by stopping all active remote proxies
  /// and reply bridges, clearing exposed actor registrations, closing all
  /// outbound peer connections and active inbound sessions, and shutting down
  /// the underlying [transport].
  ///
  /// Idempotent: calling [close] more than once returns immediately without
  /// side effects. Once closed, subsequent calls to [listen], [expose], or
  /// [remoteRef] throw a [StateError].
  Future<void> close() async {
    if (_closed) {
      return;
    }

    _closed = true;
    for (final proxy in _activeProxies.toList()) {
      system.stop(proxy);
    }
    _activeProxies.clear();

    for (final bridge in _activeReplyBridges.toList()) {
      system.stop(bridge);
    }
    _activeReplyBridges.clear();

    _exposedActors.clear();
    for (final peer in _peers.values.toList()) {
      await peer.close();
    }
    _peers.clear();

    for (final session in _inboundSessions.toList()) {
      await session.close();
    }
    _inboundSessions.clear();

    await transport.close();
  }

  /// Publishes a local [actor] under [path] so remote nodes can send messages
  /// to it via [remoteRef].
  ///
  /// Automatically unregisters [path] when [actor] terminates on [system].
  ///
  /// Throws:
  /// - [StateError] if this node has already been closed via [close] or if
  ///   [actor] is no longer active on [system].
  /// - [ArgumentError] if [path] is empty or whitespace-only, or if another
  ///   actor is already exposed under [path].
  void expose<Msg>(String path, ActorRef<Msg> actor) {
    if (_closed) {
      throw StateError('Cannot expose "$path" on a closed ActorNode.');
    }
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

    _exposedActors[path] = actor;
    system.onTerminated(actor, (_, __) => unexpose(path));
  }

  /// Starts accepting inbound remote connections on [endpoint] via [transport]
  /// and routes incoming frames to local actors registered via [expose].
  ///
  /// The format of [endpoint] is interpreted by [transport] (for example,
  /// `'127.0.0.1:0'` for [WebSocketTransport] or `'inmem://server:0'` for
  /// [InMemoryTransport]). When port `0` is specified, the underlying
  /// transport assigns an available ephemeral port and returns the resolved
  /// endpoint string (for example, `'127.0.0.1:41499'`).
  ///
  /// Throws a [StateError] if this node has already been closed via [close] or
  /// if [transport] is already listening.
  Future<String> listen(String endpoint) async {
    if (_closed) {
      throw StateError('ActorNode is already closed.');
    }

    return transport.listen(
      endpoint,
      onSession: _registerInboundSession,
    );
  }

  /// Creates a transparent local proxy [ActorRef<Msg>] that forwards all sent
  /// messages over [transport] to the actor exposed at [remotePath] on
  /// [endpoint].
  ///
  /// The returned reference behaves like any local [ActorRef<Msg>], allowing
  /// standard `send` and `askAsync` calls across node boundaries:
  /// - Outbound messages are serialized via [registry] and sent over a shared
  ///   peer session to [endpoint] (established lazily on first send).
  /// - For request-reply messages implementing [RequestMessage] (or when a
  ///   custom [extractReplyTo] callback returns a non-null `replyTo` ref), an
  ///   ephemeral reply bridge is spawned locally and bound to the lifecycle of
  ///   the caller's `replyTo` actor via `DeathWatch`, routing the remote
  ///   response back transparently.
  ///
  /// Throws a [StateError] if this node has already been closed via [close].
  ActorRef<Msg> remoteRef<Msg, ReplyMsg>(
    String endpoint,
    String remotePath, {
    ReplyExtractor<Msg, ReplyMsg>? extractReplyTo,
  }) {
    if (_closed) {
      throw StateError('Cannot create remoteRef on a closed ActorNode.');
    }

    final peer = _obtainPeer(endpoint);
    late final ActorRef<Object?> rawProxy;
    rawProxy = system.spawn<Object?>(
      'remote($remotePath@$endpoint)',
      (ctx) => Behavior<Object?>(
        (rawMsg) => _onProxyMessage<Msg, ReplyMsg>(
          rawProxy: rawProxy,
          peer: peer,
          remotePath: remotePath,
          rawMsg: rawMsg,
          extractReplyTo: extractReplyTo,
        ),
        onStop: () => _unregisterProxy(rawProxy),
      ),
    );

    _activeProxies.add(rawProxy);
    return ActorRef<Msg>.castFrom(rawProxy);
  }

  /// Removes [path] from the public remote registry.
  void unexpose(String path) {
    _exposedActors.remove(path);
  }

  void _cleanupOutboundBridge(String replyPath, ActorRef<Object?> bridge) {
    unexpose(replyPath);
    _activeReplyBridges.remove(bridge);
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

      var decodedMessage = registry.decode(messageMap);
      if (replyPath != null && decodedMessage is RequestMessage) {
        final replyBridge = _spawnInboundReplyBridge(
          session,
          replyPath: replyPath,
          targetActor: targetActor,
        );
        decodedMessage = decodedMessage.withReplyTo(replyBridge);
      }

      system.send(targetActor, decodedMessage);
    } catch (e, st) {
      system.log('[RemoteError] Failed to dispatch incoming frame: $e\n$st');
    }
  }

  _OutboundPeer _obtainPeer(String endpoint) {
    return _peers.putIfAbsent(
      endpoint,
      () => _OutboundPeer(
        endpoint,
        transport: transport,
        onMessage: _handleIncomingFrame,
        onDisconnected: () => _removePeer(endpoint),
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

    if (!_closed && session.isOpen) {
      final replyFrame = <String, dynamic>{
        'target': replyPath,
        'message': registry.encode(replyPayload),
      };
      session.send(jsonEncode(replyFrame));
    }

    return Behavior.stopped();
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

    late final ActorRef<Object?> bridge;
    bridge = system.spawn<Object?>(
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
          onStop: () => _cleanupOutboundBridge(replyPath, bridge),
        );
      },
    );

    _activeReplyBridges.add(bridge);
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
    late final ActorRef<Object?> replyBridge;
    replyBridge = system.spawn<Object?>(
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
          onStop: () => _unregisterReplyBridge(replyBridge),
        );
      },
    );

    _activeReplyBridges.add(replyBridge);
    return replyBridge;
  }

  void _unregisterInboundSession(RemoteSession session) {
    _inboundSessions.remove(session);
  }

  void _unregisterProxy(ActorRef<Object?> proxy) {
    _activeProxies.remove(proxy);
  }

  void _unregisterReplyBridge(ActorRef<Object?> replyBridge) {
    _activeReplyBridges.remove(replyBridge);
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
  final void Function() onDisconnected;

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
    await _session?.close();
    _session = null;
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

  void _handleSessionClosed() {
    _session = null;
    onDisconnected();
  }

  void _handleSessionError(
    Object err,
    StackTrace st,
    void Function(Object error, StackTrace stackTrace) onError,
  ) {
    _session = null;
    onDisconnected();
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
      onClosed: _handleSessionClosed,
      onError: (err, st) => _handleSessionError(err, st, onError),
    );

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
    onDisconnected();
    onError(err, st);
  }
}
