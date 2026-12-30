import 'dart:async';
import 'dart:io';

import '../src/extensions/remote/remote_transport.dart';

/// `dart:io` HTTP/WebSocket implementation of [RemoteTransport] for server and
/// native Dart VM environments.
///
/// Hosts an [HttpServer] when [listen] is called, upgrading incoming WebSocket
/// handshake requests into [RemoteSession] channels and rejecting plain HTTP
/// requests with `HttpStatus.badRequest`. Outbound connections established via
/// [connect] dial standard `ws://` or `wss://` endpoints using [WebSocket].
class WebSocketTransport implements RemoteTransport {
  final Set<_WebSocketSession> _sessions = {};
  HttpServer? _server;
  bool _closed = false;

  @override
  Future<void> close() async {
    if (_closed) {
      return;
    }

    _closed = true;
    await _closeAllSessions();
    await _closeHttpServer();
  }

  @override
  Future<RemoteSession> connect(String endpoint) async {
    _ensureOpen('WebSocketTransport is already closed.');

    final socket = await WebSocket.connect(endpoint);
    if (_closed) {
      await socket.close();
      throw StateError('WebSocketTransport closed during connection.');
    }

    return _adoptSocket(socket);
  }

  @override
  Future<String> listen(
    String endpoint, {
    required void Function(RemoteSession session) onSession,
  }) async {
    _ensureOpen('WebSocketTransport is already closed.');
    if (_server != null) {
      throw StateError('WebSocketTransport is already listening.');
    }

    final parsed = _parseBindEndpoint(endpoint);
    final server = await HttpServer.bind(parsed.host, parsed.port);
    if (_closed) {
      await server.close(force: true);
      throw StateError('WebSocketTransport closed during bind.');
    }

    _server = server;
    server
        .listen((request) => unawaited(_handleHttpRequest(request, onSession)));
    return '${server.address.address}:${server.port}';
  }

  void _ensureOpen(String message) {
    if (_closed) {
      throw StateError(message);
    }
  }

  _WebSocketSession _adoptSocket(WebSocket socket) {
    final session = _WebSocketSession(
      socket,
      onDisposed: _unregisterSession,
    );
    _sessions.add(session);
    return session;
  }

  void _unregisterSession(_WebSocketSession session) {
    _sessions.remove(session);
  }

  Future<void> _closeAllSessions() async {
    if (_sessions.isEmpty) {
      return;
    }

    final snapshot = _sessions.toList(growable: false);
    _sessions.clear();
    for (var i = 0; i < snapshot.length; i++) {
      await snapshot[i].close();
    }
  }

  Future<void> _closeHttpServer() async {
    final server = _server;
    _server = null;
    await server?.close(force: true);
  }

  Future<void> _handleHttpRequest(
    HttpRequest request,
    void Function(RemoteSession session) onSession,
  ) async {
    if (_closed || !WebSocketTransformer.isUpgradeRequest(request)) {
      _rejectHttpRequest(request);
      return;
    }

    try {
      final socket = await WebSocketTransformer.upgrade(request);
      if (_closed) {
        await socket.close();
        return;
      }

      onSession(_adoptSocket(socket));
    } catch (_) {
      // Handshake aborted by remote peer before upgrade completed.
    }
  }

  void _rejectHttpRequest(HttpRequest request) {
    final response = request.response;
    response.statusCode = HttpStatus.badRequest;
    unawaited(response.close());
  }

  ({String host, int port}) _parseBindEndpoint(String endpoint) {
    final normalized = endpoint.contains('://') ? endpoint : 'ws://$endpoint';
    final uri = Uri.parse(normalized);
    final host =
        uri.host.isEmpty ? InternetAddress.loopbackIPv4.address : uri.host;
    final port = uri.hasPort ? uri.port : 0;
    return (host: host, port: port);
  }
}

final class _WebSocketSession implements RemoteSession {
  final WebSocket _socket;
  final void Function(_WebSocketSession session) _onDisposed;

  RemoteFrameHandler? _onFrame;
  void Function()? _onClosed;
  void Function(Object error, StackTrace stackTrace)? _onError;
  bool _attached = false;
  bool _closed = false;

  _WebSocketSession(
    this._socket, {
    required void Function(_WebSocketSession session) onDisposed,
  }) : _onDisposed = onDisposed;

  @override
  bool get isOpen => !_closed && _socket.readyState == WebSocket.open;

  @override
  void attach({
    required RemoteFrameHandler onFrame,
    required void Function() onClosed,
    required void Function(Object error, StackTrace stackTrace) onError,
  }) {
    if (_attached) {
      throw StateError('WebSocketSession is already attached.');
    }

    _attached = true;
    _onFrame = onFrame;
    _onClosed = onClosed;
    _onError = onError;

    _socket.listen(
      _handleRawFrame,
      onDone: _handleDone,
      onError: _handleError,
    );
  }

  @override
  Future<void> close() async {
    if (!_terminateLocal()) {
      return;
    }

    await _socket.close();
    _notifyClosed();
  }

  @override
  void send(String frame) {
    if (!isOpen) {
      throw StateError('WebSocketSession is not open.');
    }

    _socket.add(frame);
  }

  bool _terminateLocal() {
    if (_closed) {
      return false;
    }

    _closed = true;
    _onDisposed(this);
    return true;
  }

  void _notifyClosed() {
    final callback = _onClosed;
    _onClosed = null;
    _onFrame = null;
    _onError = null;
    callback?.call();
  }

  void _handleRawFrame(Object? raw) {
    final handler = _onFrame;
    if (!_closed && handler != null && raw is String) {
      handler(this, raw);
    }
  }

  void _handleDone() {
    if (_terminateLocal()) {
      _notifyClosed();
    }
  }

  void _handleError(Object err, StackTrace st) {
    final errorHandler = _onError;
    if (_terminateLocal()) {
      errorHandler?.call(err, st);
      _notifyClosed();
    }
  }
}
