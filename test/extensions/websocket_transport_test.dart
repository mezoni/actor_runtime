import 'dart:io';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/json_file_journal.dart';
import 'package:actor_runtime/extensions/remote_node.dart';
import 'package:actor_runtime/extensions/websocket_transport.dart';
import 'package:test/test.dart';

final class _WsPing implements RequestMessage<_WsPing> {
  final String payload;

  @override
  final ActorRef<String> replyTo;

  const _WsPing(this.payload, this.replyTo);

  @override
  _WsPing withReplyTo(ActorRef<Object?> newReplyTo) =>
      _WsPing(payload, newReplyTo.castTo());
}

void main() {
  group('WebSocketTransport (Real Socket Smoke & Edge Cases)', () {
    late WebSocketTransport serverTransport;
    late WebSocketTransport clientTransport;

    setUp(() {
      serverTransport = WebSocketTransport();
      clientTransport = WebSocketTransport();
    });

    tearDown(() async {
      await clientTransport.close();
      await serverTransport.close();
    });

    test('1. Rejects non-WebSocket HTTP requests with 400 Bad Request',
        () async {
      final bound = await serverTransport.listen(
        '${InternetAddress.loopbackIPv4.address}:0',
        onSession: (_) {},
      );

      final httpClient = HttpClient();
      try {
        final req = await httpClient.getUrl(Uri.parse('http://$bound/'));
        final res = await req.close();
        await res.drain<void>();
        expect(res.statusCode, HttpStatus.badRequest);
      } finally {
        httpClient.close(force: true);
      }
    });

    test('2. End-to-end ActorNode request-reply over real loopback WebSocket',
        () async {
      final registry = JsonCodecRegistry()
        ..register<_WsPing>(
          TypeSerializer(
            typeKey: 'WsPing',
            toJson: (m) => {'payload': m.payload},
            fromJson: (json) => _WsPing(
              json['payload'] as String,
              ActorRef<String>('placeholder'),
            ),
          ),
        )
        ..register<String>(
          TypeSerializer(
            typeKey: 'String',
            toJson: (v) => {'value': v},
            fromJson: (json) => json['value'] as String,
          ),
        );

      final serverSystem = ActorSystem();
      final clientSystem = ActorSystem();
      final serverNode = ActorNode(
        system: serverSystem,
        registry: registry,
        transport: serverTransport,
      );
      final clientNode = ActorNode(
        system: clientSystem,
        registry: registry,
        transport: clientTransport,
      );

      try {
        final bound = await serverNode.listen(
          '${InternetAddress.loopbackIPv4.address}:0',
        );
        final echo = serverSystem.spawn<_WsPing>('Echo', (ctx) {
          return Behavior((msg) {
            ctx.send(msg.replyTo, 'ws:${msg.payload}');
            return Behavior.same();
          });
        });
        serverNode.expose('echo', echo);

        final remoteEcho = clientNode.remoteRef<_WsPing, String>(
          'ws://$bound',
          'echo',
        );
        final result = await clientSystem.askAsync<_WsPing, String>(
          remoteEcho,
          (replyTo) => _WsPing('ok', replyTo),
          timeout: const Duration(seconds: 5),
        );

        expect(result, 'ws:ok');
      } finally {
        await clientNode.close();
        await serverNode.close();
        clientSystem.terminateAll();
        serverSystem.terminateAll();
      }
    });
  });
}
