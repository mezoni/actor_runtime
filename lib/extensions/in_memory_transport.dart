import 'dart:async';
import 'dart:collection';

import 'remote_transport.dart';

/// Shared in-process virtual network routing connections between
/// [InMemoryTransport] instances by endpoint string.
///
/// Acts as the single source of truth for active in-memory listeners. Pass
/// the same [InMemoryNetwork] instance to multiple [InMemoryTransport] nodes so
/// they can discover and connect to each other without opening OS network
/// ports.
class InMemoryNetwork {
  final Map<String, void Function(RemoteSession session)> _listeners = {};
  int _ephemeralCounter = 0;

  /// Registers an inbound session listener for [endpoint] and returns the
  /// resolved endpoint address.
  ///
  /// If [endpoint] ends with `:0`, automatically allocates a unique ephemeral
  /// port number (starting at `40001`) and returns the resolved address.
  ///
  /// Throws a [StateError] if an active listener is already registered under
  /// the resolved endpoint.
  String register(
    String endpoint,
    void Function(RemoteSession session) onSession,
  ) {
    final resolved = _resolveEndpoint(endpoint);
    if (_listeners.containsKey(resolved)) {
      throw StateError('Endpoint "$resolved" is already bound.');
    }
    _listeners[resolved] = onSession;
    return resolved;
  }

  /// Removes the listener registration for [endpoint] from this network.
  ///
  /// No-op if [endpoint] is not currently registered.
  void unregister(String endpoint) {
    _listeners.remove(endpoint);
  }

  /// Looks up the active session listener registered for [endpoint], or
  /// returns `null` if no listener is bound there.
  void Function(RemoteSession session)? lookup(String endpoint) {
    return _listeners[endpoint];
  }

  String _resolveEndpoint(String endpoint) {
    if (endpoint.endsWith(':0')) {
      final prefix = endpoint.substring(0, endpoint.length - 2);
      return '$prefix:${40000 + (++_ephemeralCounter)}';
    }
    return endpoint;
  }
}

/// Pure-Dart in-memory implementation of [RemoteTransport] for deterministic
/// unit testing, multi-system in-process communication, and Web/Wasm
/// environments.
///
/// Delivers frames asynchronously via microtasks to preserve realistic
/// non-reentrant actor messaging semantics while avoiding real OS socket I/O
/// and port contention.
class InMemoryTransport implements RemoteTransport {
  /// Virtual network bus used to register and discover endpoints.
  final InMemoryNetwork network;
  final Set<_InMemorySession> _sessions = {};
  String? _boundEndpoint;
  bool _closed = false;

  /// Creates an [InMemoryTransport] attached to [network].
  ///
  /// If [network] is omitted, a dedicated isolated [InMemoryNetwork] is created
  /// (suitable for single-node tests). To connect two or more nodes, pass the
  /// same [InMemoryNetwork] instance to each node's transport.
  InMemoryTransport({InMemoryNetwork? network})
      : network = network ?? InMemoryNetwork();

  @override
  Future<RemoteSession> connect(String endpoint) async {
    if (_closed) {
      throw StateError('InMemoryTransport is already closed.');
    }

    final listener = network.lookup(endpoint);
    if (listener == null) {
      throw StateError('No listener bound at endpoint "$endpoint".');
    }

    late final _InMemorySession clientSession;
    clientSession = _InMemorySession(
      onDisposed: () => _unregisterSession(clientSession),
    );
    late final _InMemorySession serverSession;
    serverSession = _InMemorySession(
      onDisposed: () => _unregisterSession(serverSession),
    );

    clientSession._bindPeer(serverSession);
    serverSession._bindPeer(clientSession);

    _sessions.add(clientSession);
    _sessions.add(serverSession);

    scheduleMicrotask(() => _notifyInboundSession(listener, serverSession));
    return clientSession;
  }

  @override
  Future<String> listen(
    String endpoint, {
    required void Function(RemoteSession session) onSession,
  }) async {
    if (_closed) {
      throw StateError('InMemoryTransport is already closed.');
    }
    if (_boundEndpoint != null) {
      throw StateError('InMemoryTransport is already listening.');
    }

    final resolved = network.register(endpoint, onSession);
    _boundEndpoint = resolved;
    return resolved;
  }

  @override
  Future<void> close() async {
    if (_closed) {
      return;
    }

    _closed = true;
    final bound = _boundEndpoint;
    if (bound != null) {
      network.unregister(bound);
      _boundEndpoint = null;
    }

    for (final session in _sessions.toList()) {
      await session.close();
    }
    _sessions.clear();
  }

  void _notifyInboundSession(
    void Function(RemoteSession session) listener,
    _InMemorySession session,
  ) {
    if (_closed || !session.isOpen) {
      unawaited(session.close());
      return;
    }
    listener(session);
  }

  void _unregisterSession(_InMemorySession session) {
    _sessions.remove(session);
  }
}

final class _InMemorySession implements RemoteSession {
  final void Function() _onDisposed;
  final ListQueue<String> _bufferedFrames = ListQueue<String>();

  _InMemorySession? _peer;
  RemoteFrameHandler? _onFrame;
  void Function()? _onClosed;
  bool _closed = false;

  _InMemorySession({
    required void Function() onDisposed,
  }) : _onDisposed = onDisposed;

  void _bindPeer(_InMemorySession peer) {
    _peer = peer;
  }

  @override
  bool get isOpen => !_closed;

  @override
  void send(String frame) {
    if (!isOpen) {
      throw StateError('InMemorySession is not open.');
    }

    final peer = _peer;
    if (peer == null || !peer.isOpen) {
      throw StateError('Remote peer session is closed.');
    }

    scheduleMicrotask(() => peer._receiveFrame(frame));
  }

  @override
  void attach({
    required RemoteFrameHandler onFrame,
    required void Function() onClosed,
    required void Function(Object error, StackTrace stackTrace) onError,
  }) {
    _onFrame = onFrame;
    _onClosed = onClosed;

    if (_closed) {
      scheduleMicrotask(onClosed);
      return;
    }

    while (_bufferedFrames.isNotEmpty) {
      final frame = _bufferedFrames.removeFirst();
      scheduleMicrotask(() => _deliverFrame(frame));
    }
  }

  @override
  Future<void> close() async {
    if (_closed) {
      return;
    }

    _closed = true;
    _bufferedFrames.clear();
    _onDisposed();

    final peer = _peer;
    _peer = null;
    if (peer != null && peer.isOpen) {
      scheduleMicrotask(peer._handlePeerClosed);
    }

    final onClosed = _onClosed;
    _onClosed = null;
    if (onClosed != null) {
      onClosed();
    }
  }

  void _receiveFrame(String frame) {
    if (_closed) {
      return;
    }

    if (_onFrame == null) {
      _bufferedFrames.addLast(frame);
      return;
    }

    _deliverFrame(frame);
  }

  void _deliverFrame(String frame) {
    final handler = _onFrame;
    if (!_closed && handler != null) {
      handler(this, frame);
    }
  }

  void _handlePeerClosed() {
    if (_closed) {
      return;
    }

    _closed = true;
    _bufferedFrames.clear();
    _peer = null;
    _onDisposed();

    final onClosed = _onClosed;
    _onClosed = null;
    if (onClosed != null) {
      onClosed();
    }
  }
}
