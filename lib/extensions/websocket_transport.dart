import 'dart:async';
import 'dart:io';

import 'remote_transport.dart';

/// `dart:io` HTTP/WebSocket implementation of [RemoteTransport] for server and
/// native Dart VM environments.
///
/// Hosts an [HttpServer] when [listen] is called, upgrading incoming WebSocket
/// handshake requests into [RemoteSession] channels and rejecting plain HTTP
/// requests with [HttpStatus.badRequest]. Outbound connections established via
/// [connect] dial standard `ws://` or `wss://` endpoints using [WebSocket].
///
/// Tracks all active sockets and closes both client connections and the bound
/// HTTP server when [close] is invoked.
class WebSocketTransport implements RemoteTransport {
  final Set<WebSocket> _sockets = {};
  HttpServer? _server;
  bool _closed = false;

  @override
  Future<void> close() async {
    if (_closed) {
      return;
    }

    _closed = true;
    for (final socket in _sockets.toList()) {
      await socket.close();
    }
    _sockets.clear();

    await _server?.close(force: true);
    _server = null;
  }

  @override
  Future<RemoteSession> connect(String endpoint) async {
    if (_closed) {
      throw StateError('WebSocketTransport is already closed.');
    }

    final socket = await WebSocket.connect(endpoint);
    if (_closed) {
      await socket.close();
      throw StateError('WebSocketTransport closed during connection.');
    }

    _sockets.add(socket);
    return _WebSocketSession(
      socket,
      onDisposed: () => _unregisterSocket(socket),
    );
  }

  @override
  Future<String> listen(
    String endpoint, {
    required void Function(RemoteSession session) onSession,
  }) async {
    if (_closed) {
      throw StateError('WebSocketTransport is already closed.');
    }
    if (_server != null) {
      throw StateError('WebSocketTransport is already listening.');
    }

    final parsed = _parseBindEndpoint(endpoint);
    final server = await HttpServer.bind(parsed.host, parsed.port);
    _server = server;

    server.listen((request) => _handleHttpRequest(request, onSession));
    return '${server.address.address}:${server.port}';
  }

  Future<void> _handleHttpRequest(
    HttpRequest request,
    void Function(RemoteSession session) onSession,
  ) async {
    if (_closed || !WebSocketTransformer.isUpgradeRequest(request)) {
      final response = request.response;
      response.statusCode = HttpStatus.badRequest;
      unawaited(response.close());
      return;
    }

    final socket = await WebSocketTransformer.upgrade(request);
    if (_closed) {
      await socket.close();
      return;
    }

    _sockets.add(socket);
    final session = _WebSocketSession(
      socket,
      onDisposed: () => _unregisterSocket(socket),
    );
    onSession(session);
  }

  ({String host, int port}) _parseBindEndpoint(String endpoint) {
    final normalized = endpoint.contains('://') ? endpoint : 'ws://$endpoint';
    final uri = Uri.parse(normalized);
    final host =
        uri.host.isEmpty ? InternetAddress.loopbackIPv4.address : uri.host;
    final port = uri.hasPort ? uri.port : 0;
    return (host: host, port: port);
  }

  void _unregisterSocket(WebSocket socket) {
    _sockets.remove(socket);
  }
}

final class _WebSocketSession implements RemoteSession {
  final WebSocket _socket;
  final void Function() _onDisposed;
  bool _closed = false;

  _WebSocketSession(this._socket, {required void Function() onDisposed})
      : _onDisposed = onDisposed;

  @override
  bool get isOpen => !_closed && _socket.readyState == WebSocket.open;

  @override
  void attach({
    required RemoteFrameHandler onFrame,
    required void Function() onClosed,
    required void Function(Object error, StackTrace stackTrace) onError,
  }) {
    _socket.listen(
      (raw) => _dispatchRaw(raw, onFrame),
      onDone: () => _handleDone(onClosed),
      onError: (Object err, StackTrace st) =>
          _handleError(err, st, onError, onClosed),
    );
  }

  @override
  Future<void> close() async {
    if (_closed) {
      return;
    }
    _closed = true;
    _onDisposed();
    await _socket.close();
  }

  @override
  void send(String frame) {
    if (!isOpen) {
      throw StateError('WebSocketSession is not open.');
    }
    _socket.add(frame);
  }

  void _dispatchRaw(Object? raw, RemoteFrameHandler onFrame) {
    if (!_closed && raw is String) {
      onFrame(this, raw);
    }
  }

  void _handleDone(void Function() onClosed) {
    if (_closed) {
      return;
    }
    _closed = true;
    _onDisposed();
    onClosed();
  }

  void _handleError(
    Object err,
    StackTrace st,
    void Function(Object error, StackTrace stackTrace) onError,
    void Function() onClosed,
  ) {
    if (_closed) {
      return;
    }
    _closed = true;
    _onDisposed();
    onError(err, st);
    onClosed();
  }
}
