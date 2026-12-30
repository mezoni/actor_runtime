import 'dart:async';
import 'dart:collection';

import '../../../actors.dart';
import 'remote_transport.dart';

/// Shared in-process virtual network routing connections between
/// [InMemoryTransport] instances by endpoint string.
class InMemoryNetwork {
  final Map<String, void Function(RemoteSession session)> _listeners = {};

  int _ephemeralCounter = 0;

  /// Creates an empty [InMemoryNetwork] registry.
  InMemoryNetwork();

  /// Looks up the active session listener registered for [endpoint], or
  /// returns `null` if none is registered.
  void Function(RemoteSession session)? lookup(String endpoint) {
    return _listeners[endpoint];
  }

  /// Registers an inbound session listener for [endpoint] and returns the
  /// resolved endpoint address.
  ///
  /// If [endpoint] ends with `:0`, assigns a unique ephemeral port number and
  /// returns the resolved endpoint string. Throws a [StateError] if the
  /// resolved endpoint is already registered.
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
  void unregister(String endpoint) {
    _listeners.remove(endpoint);
  }

  String _resolveEndpoint(String endpoint) {
    if (endpoint.endsWith(':0')) {
      final prefix = endpoint.substring(0, endpoint.length - 2);
      return '$prefix:${40000 + (++_ephemeralCounter)}';
    }

    return endpoint;
  }
}

/// Pure-Dart in-memory implementation of [RemoteTransport] backed by a
/// [Scheduler] for deterministic asynchronous frame delivery.
class InMemoryTransport implements RemoteTransport {
  /// Virtual network bus used to register and discover endpoints.
  final InMemoryNetwork network;

  /// Scheduler driving asynchronous handshakes, frame deliveries, and peer
  /// disconnect notifications (defaults to [DefaultScheduler]).
  final Scheduler scheduler;

  /// Simulated one-way network latency applied to transport operations.
  final Duration latency;

  final Set<_InMemorySession> _sessions = {};
  late final _TimerBag _timers = _TimerBag(scheduler);

  String? _boundEndpoint;
  bool _closed = false;

  /// Creates an [InMemoryTransport] attached to [network] and driven by
  /// [scheduler] (defaults to [DefaultScheduler]).
  InMemoryTransport({
    InMemoryNetwork? network,
    Scheduler? scheduler,
    this.latency = Duration.zero,
  })  : network = network ?? InMemoryNetwork(),
        scheduler = scheduler ?? DefaultScheduler();

  @override
  Future<void> close() async {
    if (_closed) {
      return;
    }

    _closed = true;
    _unbindEndpoint();
    _timers.cancelAll();
    await _closeAllSessions();
  }

  @override
  Future<RemoteSession> connect(String endpoint) async {
    _ensureOpen();
    final listener = _resolveListener(endpoint);

    final client = _createSession();
    final server = _createSession();
    client._bindPeer(server);
    server._bindPeer(client);

    _timers.schedule(latency, () => _notifyInboundSession(listener, server));
    return client;
  }

  @override
  Future<String> listen(
    String endpoint, {
    required void Function(RemoteSession session) onSession,
  }) async {
    _ensureOpen();
    if (_boundEndpoint != null) {
      throw StateError('InMemoryTransport is already listening.');
    }

    final resolved = network.register(endpoint, onSession);
    _boundEndpoint = resolved;
    return resolved;
  }

  Future<void> _closeAllSessions() async {
    final snapshot = _sessions.toList(growable: false);
    _sessions.clear();
    for (var i = 0; i < snapshot.length; i++) {
      await snapshot[i].close();
    }
  }

  _InMemorySession _createSession() {
    final session = _InMemorySession(
      scheduler: scheduler,
      latency: latency,
      onDisposed: _unregisterSession,
    );
    _sessions.add(session);
    return session;
  }

  void _ensureOpen() {
    if (_closed) {
      throw StateError('InMemoryTransport is already closed.');
    }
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

  void Function(RemoteSession session) _resolveListener(String endpoint) {
    final listener = network.lookup(endpoint);
    if (listener == null) {
      throw StateError('No listener bound at endpoint "$endpoint".');
    }
    return listener;
  }

  void _unbindEndpoint() {
    final bound = _boundEndpoint;
    if (bound != null) {
      _boundEndpoint = null;
      network.unregister(bound);
    }
  }

  void _unregisterSession(_InMemorySession session) {
    _sessions.remove(session);
  }
}

final class _InMemorySession implements RemoteSession {
  final Duration _latency;
  final void Function(_InMemorySession session) _onDisposed;
  final ListQueue<String> _bufferedFrames = ListQueue<String>();
  late final _TimerBag _timers;

  _InMemorySession? _peer;
  RemoteFrameHandler? _onFrame;
  void Function()? _onClosed;
  bool _closed = false;

  _InMemorySession({
    required Scheduler scheduler,
    required Duration latency,
    required void Function(_InMemorySession session) onDisposed,
  })  : _latency = latency,
        _onDisposed = onDisposed {
    _timers = _TimerBag(scheduler);
  }

  @override
  bool get isOpen => !_closed;

  @override
  void attach({
    required RemoteFrameHandler onFrame,
    required void Function() onClosed,
    required void Function(Object error, StackTrace stackTrace) onError,
  }) {
    _onFrame = onFrame;
    _onClosed = onClosed;

    if (_closed) {
      _timers.schedule(Duration.zero, _notifyClosed);
      return;
    }

    if (_bufferedFrames.isNotEmpty) {
      _timers.schedule(Duration.zero, _flushBufferedFrames);
    }
  }

  @override
  Future<void> close() async {
    final peer = _detachPeer();
    if (!_terminateLocal()) {
      return;
    }

    peer?._notifyRemoteDisconnect();
  }

  @override
  void send(String frame) {
    if (!isOpen) {
      throw StateError('InMemorySession is not open.');
    }

    final peer = _peer;
    if (peer == null || !peer.isOpen) {
      throw StateError('Remote peer session is closed.');
    }

    peer._enqueueIncomingFrame(frame);
  }

  void _bindPeer(_InMemorySession peer) {
    _peer = peer;
  }

  void _deliverFrame(String frame) {
    final handler = _onFrame;
    if (!_closed && handler != null) {
      handler(this, frame);
    }
  }

  _InMemorySession? _detachPeer() {
    final peer = _peer;
    _peer = null;
    return peer;
  }

  void _enqueueIncomingFrame(String frame) {
    if (_closed) {
      return;
    }
    _timers.schedule(_latency, () => _receiveFrame(frame));
  }

  void _flushBufferedFrames() {
    while (!_closed && _onFrame != null && _bufferedFrames.isNotEmpty) {
      _deliverFrame(_bufferedFrames.removeFirst());
    }
  }

  void _handlePeerClosed() {
    _terminateLocal();
  }

  void _notifyClosed() {
    final callback = _onClosed;
    _onClosed = null;
    callback?.call();
  }

  void _notifyRemoteDisconnect() {
    if (_closed) {
      return;
    }
    _timers.schedule(_latency, _handlePeerClosed);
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

  bool _terminateLocal() {
    if (_closed) {
      return false;
    }

    _closed = true;
    _peer = null;
    _bufferedFrames.clear();
    _timers.cancelAll();
    _onDisposed(this);
    _notifyClosed();
    return true;
  }
}

/// Single source of truth for lifecycle-bound scheduled timers.
final class _TimerBag {
  final Scheduler _scheduler;
  final Set<Timer> _active = {};
  bool _disposed = false;

  _TimerBag(this._scheduler);

  void cancelAll() {
    if (_disposed) {
      return;
    }

    _disposed = true;
    if (_active.isEmpty) {
      return;
    }

    final snapshot = _active.toList(growable: false);
    _active.clear();
    for (var i = 0; i < snapshot.length; i++) {
      snapshot[i].cancel();
    }
  }

  void schedule(Duration delay, void Function() action) {
    if (_disposed) {
      return;
    }

    late final Timer timer;
    var completed = false;
    timer = _scheduler.schedule(delay, () {
      completed = true;
      _active.remove(timer);
      if (!_disposed) {
        action();
      }
    });

    if (!completed && !_disposed) {
      _active.add(timer);
    }
  }
}
