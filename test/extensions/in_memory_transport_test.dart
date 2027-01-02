import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/src/extensions/remote/in_memory_transport.dart';
import 'package:actor_runtime/src/extensions/remote/remote_transport.dart';
import 'package:test/test.dart';

void main() {
  group('InMemoryTransport (Before / During / After)', () {
    late ActorTestKit kit;
    late InMemoryNetwork network;
    late InMemoryTransport serverTransport;
    late InMemoryTransport clientTransport;

    setUp(() {
      kit = ActorTestKit();
      network = InMemoryNetwork();
      serverTransport = InMemoryTransport(
        network: network,
        scheduler: kit.scheduler,
      );
      clientTransport = InMemoryTransport(
        network: network,
        scheduler: kit.scheduler,
      );
    });

    tearDown(() async {
      await clientTransport.close();
      await serverTransport.close();
      kit.system.terminateAll();
    });

    test(
        '1. Before: rejects connection to unbound endpoint, duplicate listen, and closed transport',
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

      await clientTransport.close();
      await expectLater(
        () => clientTransport.connect(bound),
        throwsStateError,
      );
    });

    test(
        '2. During: delivers bidirectional frames and buffers early messages before attach',
        () async {
      final serverFrames = <Object?>[];
      final clientFrames = <Object?>[];

      final bound = await serverTransport.listen(
        'inmem://node:0',
        onSession: (session) {
          session.attach(
            onFrame: (_, frame) {
              serverFrames.add(frame);
              if (serverFrames.length == 2) {
                session.send('pong');
              }
            },
            onClosed: () {},
            onError: (_, __) {},
          );
        },
      );

      final clientSession = await clientTransport.connect(bound);
      clientSession.send('ping-1');
      clientSession.send('ping-2');

      expect(serverFrames, isEmpty);
      expect(clientFrames, isEmpty);

      clientSession.attach(
        onFrame: (_, frame) => clientFrames.add(frame),
        onClosed: () {},
        onError: (_, __) {},
      );

      kit.advanceTime(Duration.zero);

      expect(serverFrames, ['ping-1', 'ping-2']);
      expect(clientFrames, ['pong']);
    });

    test('2b. During: simulated latency delays delivery along virtual clock',
        () async {
      final delayedClient = InMemoryTransport(
        network: network,
        scheduler: kit.scheduler,
        latency: const Duration(milliseconds: 50),
      );
      addTearDown(delayedClient.close);

      final received = <Object?>[];
      final bound = await serverTransport.listen(
        'inmem://delayed:0',
        onSession: (session) {
          session.attach(
            onFrame: (_, frame) => received.add(frame),
            onClosed: () {},
            onError: (_, __) {},
          );
        },
      );

      final clientSession = await delayedClient.connect(bound);
      clientSession.attach(
        onFrame: (_, __) {},
        onClosed: () {},
        onError: (_, __) {},
      );
      clientSession.send('hello');

      kit.advanceTime(const Duration(milliseconds: 49));
      expect(received, isEmpty);

      kit.advanceTime(const Duration(milliseconds: 1));
      expect(received, ['hello']);
    });

    test(
        '3. After: closing session notifies peer via virtual clock, delivers in-flight frames first, and is idempotent',
        () async {
      var peerClosedCount = 0;
      final serverFrames = <Object?>[];
      late RemoteSession serverSideSession;

      final bound = await serverTransport.listen(
        'inmem://node:0',
        onSession: (session) {
          serverSideSession = session;
          session.attach(
            onFrame: (_, frame) => serverFrames.add(frame),
            onClosed: () => peerClosedCount++,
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

      kit.advanceTime(Duration.zero);

      clientSession.send('in-flight');
      await clientSession.close();
      await clientSession.close();

      expect(clientSession.isOpen, isFalse);
      expect(() => clientSession.send('late'), throwsStateError);

      kit.advanceTime(Duration.zero);

      expect(serverFrames, ['in-flight']);
      expect(serverSideSession.isOpen, isFalse);
      expect(peerClosedCount, 1);
    });
  });
}
