import 'dart:async';
import 'dart:collection';
import 'dart:convert';
import 'dart:io';

import '../actors.dart';
import 'json_file_journal.dart';

/// Optional function extracting an explicit `replyTo` reference from [msg].
///
/// If omitted, [ActorNode.remoteRef] automatically extracts `msg.replyTo`
/// whenever [msg] implements [RequestMessage].
typedef ReplyExtractor<Msg, ReplyMsg> = ActorRef<ReplyMsg>? Function(Msg msg);

class ActorNode {
  final ActorSystem system;

  final JsonCodecRegistry registry;

  final Map<String, AnyActorRef> _exposedActors = {};

  final Map<String, _OutboundPeer> _peers = {};

  final Set<WebSocket> _inboundSockets = {};

  final Set<AnyActorRef> _activeReplyBridges = {};

  final Set<AnyActorRef> _activeProxies = {};

  HttpServer? _server;

  int _replyCounter = 0;

  bool _closed = false;

  ActorNode({
    required this.system,
    required this.registry,
  });

  /// Binds an HTTP/WebSocket server on [address]:[port] to accept remote messages.
  Future<int> bind({
    required Object address,
    int port = 0,
  }) async {
    if (_closed) {
      throw StateError('ActorNode is already closed.');
    }

    if (_server != null) {
      throw StateError('ActorNode is already bound.');
    }

    final server = await HttpServer.bind(address, port);
    _server = server;
    server.listen((request) async {
      if (_closed || !WebSocketTransformer.isUpgradeRequest(request)) {
        final response = request.response;
        response.statusCode = HttpStatus.badRequest;
        unawaited(response.close());
        return;
      }

      final socket = await WebSocketTransformer.upgrade(request);
      _inboundSockets.add(socket);
      socket.listen(
        (raw) {
          _handleIncomingFrame(socket, raw);
        },
        onDone: () {
          _inboundSockets.remove(socket);
        },
        onError: (_) {
          return _inboundSockets.remove(socket);
        },
      );
    });

    return server.port;
  }

  /// Closes all outbound connections, active client sockets, proxies,
  /// reply bridges, and the HTTP server.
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
    for (final socket in _inboundSockets.toList()) {
      await socket.close();
    }

    _inboundSockets.clear();

    await _server?.close(force: true);
    _server = null;
  }

  /// Exposes a local [actor] under [path] so remote nodes can send messages to it.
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
    system.onTerminated(actor, (_, __) {
      _exposedActors.remove(path);
    });
  }

  /// Creates a transparent local proxy [ActorRef<Msg>] forwarding all messages
  /// over WebSocket to the actor exposed at [remotePath] on [wsUrl].
  ActorRef<Msg> remoteRef<Msg, ReplyMsg>(
    String wsUrl,
    String remotePath, {
    ReplyExtractor<Msg, ReplyMsg>? extractReplyTo,
  }) {
    if (_closed) {
      throw StateError('Cannot create remoteRef on a closed ActorNode.');
    }

    final peer = _obtainPeer(wsUrl);
    late final ActorRef<Object?> rawProxy;
    rawProxy = system.spawn<Object?>(
      'remote($remotePath@$wsUrl)',
      (ctx) {
        return Behavior<Object?>(
          (rawMsg) {
            return _onProxyMessage<Msg, ReplyMsg>(
              rawProxy: rawProxy,
              peer: peer,
              remotePath: remotePath,
              rawMsg: rawMsg,
              extractReplyTo: extractReplyTo,
            );
          },
          onStop: () {
            _unregisterProxy(rawProxy);
          },
        );
      },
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

  void _handleIncomingFrame(WebSocket socket, Object? raw) {
    if (_closed || raw is! String) {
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
          socket,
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

  _OutboundPeer _obtainPeer(String wsUrl) {
    return _peers.putIfAbsent(
      wsUrl,
      () {
        return _OutboundPeer(
          wsUrl,
          onMessage: _handleIncomingFrame,
          onDisconnected: () {
            _removePeer(wsUrl);
          },
        );
      },
    );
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
      onError: (err, st) {
        _forwardProxyError(rawProxy, err, st);
      },
    );

    return Behavior.same();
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
          onTerminated: (_) {
            return const _LocalReplyTerminated();
          },
        );

        return Behavior<Object?>(
          (incoming) {
            return _onOutboundBridgeMessage<ReplyMsg>(
              bCtx: bCtx,
              localReplyRef: localReplyRef,
              incoming: incoming,
            );
          },
          onStop: () {
            _cleanupOutboundBridge(replyPath, bridge);
          },
        );
      },
    );

    _activeReplyBridges.add(bridge);
    _exposedActors[replyPath] = bridge;
    return replyPath;
  }

  void _removePeer(String wsUrl) {
    _peers.remove(wsUrl);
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
    WebSocket socket, {
    required String replyPath,
    required AnyActorRef targetActor,
  }) {
    late final ActorRef<Object?> replyBridge;
    replyBridge = system.spawn<Object?>(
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
            if (replyPayload is _InboundTargetTerminated) {
              return Behavior.stopped();
            }

            if (!_closed && socket.readyState == WebSocket.open) {
              final replyFrame = <String, dynamic>{
                'target': replyPath,
                'message': registry.encode(replyPayload),
              };
              socket.add(jsonEncode(replyFrame));
            }

            return Behavior.stopped();
          },
          onStop: () {
            _activeReplyBridges.remove(replyBridge);
          },
        );
      },
    );

    _activeReplyBridges.add(replyBridge);
    return replyBridge;
  }

  void _unregisterProxy(ActorRef<Object?> proxy) {
    _activeProxies.remove(proxy);
  }
}

final class _FailRemoteProxy {
  final Object error;
  final StackTrace stackTrace;

  _FailRemoteProxy(this.error, this.stackTrace);
}

final class _InboundTargetTerminated {
  const _InboundTargetTerminated();
}

final class _LocalReplyTerminated {
  const _LocalReplyTerminated();
}

class _OutboundPeer {
  final String wsUrl;
  final void Function(WebSocket socket, Object? raw) onMessage;
  final void Function() onDisconnected;

  final ListQueue<String> _pendingFrames = ListQueue<String>();
  WebSocket? _socket;
  bool _connecting = false;
  bool _closed = false;

  _OutboundPeer(
    this.wsUrl, {
    required this.onMessage,
    required this.onDisconnected,
  });

  Future<void> close() async {
    _closed = true;
    _pendingFrames.clear();
    await _socket?.close();
    _socket = null;
  }

  void send(
    String encodedFrame, {
    required void Function(Object error, StackTrace stackTrace) onError,
  }) {
    if (_closed) {
      onError(StateError('Connection to $wsUrl is closed'), StackTrace.current);
      return;
    }

    final socket = _socket;
    if (socket != null && socket.readyState == WebSocket.open) {
      socket.add(encodedFrame);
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
      WebSocket.connect(wsUrl).then(
        (ws) {
          if (_closed) {
            unawaited(ws.close());
            return;
          }

          _connecting = false;
          _socket = ws;
          ws.listen(
            (raw) {
              onMessage(ws, raw);
            },
            onDone: () {
              _socket = null;
              onDisconnected();
            },
            onError: (Object err, StackTrace st) {
              _socket = null;
              onDisconnected();
              onError(err, st);
            },
          );

          while (_pendingFrames.isNotEmpty) {
            ws.add(_pendingFrames.removeFirst());
          }
        },
        onError: (Object err, StackTrace st) {
          _connecting = false;
          _pendingFrames.clear();
          onDisconnected();
          onError(err, st);
        },
      ),
    );
  }
}
