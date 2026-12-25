import 'dart:async';

import 'package:actor_runtime/extensions/in_memory_transport.dart';
import 'package:actor_runtime/extensions/remote_transport.dart';
import 'package:test/test.dart';

void main() {
  group('InMemoryTransport (Before / During / After)', () {
    late InMemoryNetwork network;
    late InMemoryTransport serverTransport;
    late InMemoryTransport clientTransport;

    setUp(() {
      network = InMemoryNetwork();
      serverTransport = InMemoryTransport(network: network);
      clientTransport = InMemoryTransport(network: network);
    });

    tearDown(() async {
      await clientTransport.close();
      await serverTransport.close();
    });

    test(
        '1. Before: rejects connection to unbound endpoint and duplicate listen',
        () async {
      await expectLater(
        () => clientTransport.connect('inmem://missing:8080'),
        throwsStateError,
      );

      final bound = await serverTransport.listen(
        'inmem://node:0',
        onSession: (_) {},
      );
      expect(bound, startsWith('inmem://node:'));

      await expectLater(
        () => serverTransport.listen('inmem://other:0', onSession: (_) {}),
        throwsStateError,
      );
    });

    test(
        '2. During: delivers bidirectional frames and buffers early messages before attach',
        () async {
      final serverFrames = <String>[];
      final clientFrames = <String>[];
      final serverReceivedAll = Completer<void>();
      final clientReceivedReply = Completer<void>();

      final bound = await serverTransport.listen(
        'inmem://node:0',
        onSession: (session) {
          session.attach(
            onFrame: (_, frame) {
              serverFrames.add(frame);
              if (serverFrames.length == 2) {
                session.send('pong');
                if (!serverReceivedAll.isCompleted) {
                  serverReceivedAll.complete();
                }
              }
            },
            onClosed: () {},
            onError: (_, __) {},
          );
        },
      );

      final clientSession = await clientTransport.connect(bound);
      // Send frames before attach() to verify buffering
      clientSession.send('ping-1');
      clientSession.send('ping-2');

      clientSession.attach(
        onFrame: (_, frame) {
          clientFrames.add(frame);
          if (!clientReceivedReply.isCompleted) {
            clientReceivedReply.complete();
          }
        },
        onClosed: () {},
        onError: (_, __) {},
      );

      await serverReceivedAll.future.timeout(const Duration(seconds: 2));
      await clientReceivedReply.future.timeout(const Duration(seconds: 2));

      expect(serverFrames, ['ping-1', 'ping-2']);
      expect(clientFrames, ['pong']);
    });

    test(
        '3. After: closing session notifies remote peer and rejects further sends',
        () async {
      final peerClosed = Completer<void>();
      late RemoteSession serverSideSession;

      final bound = await serverTransport.listen(
        'inmem://node:0',
        onSession: (session) {
          serverSideSession = session;
          session.attach(
            onFrame: (_, __) {},
            onClosed: () {
              if (!peerClosed.isCompleted) {
                peerClosed.complete();
              }
            },
            onError: (_, __) {},
          );
        },
      );

      final clientSession = await clientTransport.connect(bound);
      clientSession.attach(
        onFrame: (_, __) {},
        onClosed: () {},
        onError: (_, __) {},
      );

      await clientSession.close();
      await peerClosed.future.timeout(const Duration(seconds: 2));

      expect(clientSession.isOpen, isFalse);
      expect(serverSideSession.isOpen, isFalse);
      expect(() => clientSession.send('late'), throwsStateError);
    });
  });
}
