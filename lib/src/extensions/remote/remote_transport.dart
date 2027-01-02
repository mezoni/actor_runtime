import 'dart:async';

/// Callback invoked when a raw serialized envelope arrives from a remote peer
/// over an active [RemoteSession].
///
/// The [session] parameter identifies the inbound channel that received [frame],
/// allowing the node to route request-reply responses back over the exact same
/// connection.
typedef RemoteFrameHandler = void Function(
    RemoteSession session, Object? frame);

/// Represents an active bidirectional communication channel with a remote peer.
///
/// Decouples `ActorNode` from concrete networking primitives (`dart:io`
/// `WebSocket`, raw `Socket`, `package:web_socket_channel`, gRPC streams, or
/// in-memory test channels), enabling cross-platform compilation and
/// deterministic unit testing without real OS sockets.
abstract interface class RemoteSession {
  /// Whether this session is currently open and able to transmit frames via
  /// [send].
  bool get isOpen;

  /// Sends a serialized [frame] to the connected remote peer.
  ///
  /// Throws a [StateError] if this session is already closed or not yet ready
  /// to transmit.
  void send(Object? frame);

  /// Attaches lifecycle and message handlers for incoming frames, peer
  /// closure, and transport-level errors.
  ///
  /// Implementations should flush any frames buffered prior to [attach] once
  /// handlers are registered.
  void attach({
    required RemoteFrameHandler onFrame,
    required void Function() onClosed,
    required void Function(Object error, StackTrace stackTrace) onError,
  });

  /// Gracefully closes this session and releases any underlying transport
  /// resources.
  ///
  /// Idempotent: subsequent calls after the first have no effect.
  Future<void> close();
}

/// Pluggable transport driver responsible for establishing outbound
/// [RemoteSession] sessions and optionally accepting inbound sessions from
/// remote peers.
abstract interface class RemoteTransport {
  /// Opens a new outbound [RemoteSession] connected to the remote peer at
  /// [endpoint] (for example, `'ws://127.0.0.1:8080'` or
  /// `'inmem://server:40001'`).
  ///
  /// Throws a [StateError] or transport-specific exception if this transport is
  /// closed or if the remote endpoint cannot be reached.
  Future<RemoteSession> connect(String endpoint);

  /// Starts accepting inbound [RemoteSession] sessions on [endpoint] (for
  /// example, `'127.0.0.1:0'` or `'inmem://server:0'`), invoking [onSession]
  /// for each newly connected peer.
  ///
  /// Returns the resolved bound endpoint string, which is particularly useful
  /// when binding to port `0` to discover the assigned ephemeral port.
  ///
  /// Throws a [StateError] if this transport is already listening or has been
  /// closed via [close], or an [UnsupportedError] on client-only platforms that
  /// cannot host inbound servers.
  Future<String> listen(
    String endpoint, {
    required void Function(RemoteSession session) onSession,
  });

  /// Stops listening for new inbound connections and closes all active server
  /// and session resources owned by this transport.
  ///
  /// Idempotent: calling [close] more than once returns immediately without
  /// side effects.
  Future<void> close();
}
