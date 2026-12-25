import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/in_memory_transport.dart';
import 'package:actor_runtime/extensions/json_file_journal.dart';
import 'package:actor_runtime/extensions/remote_node.dart';
import 'package:test/test.dart';

final class _EchoReq implements RequestMessage<_EchoReq> {
  final String text;

  @override
  final ActorRef<String> replyTo;

  const _EchoReq(this.text, this.replyTo);

  @override
  _EchoReq withReplyTo(ActorRef<Object?> newReplyTo) =>
      _EchoReq(text, newReplyTo.castTo());
}

void main() {
  group('ActorNode (Before / During / After via ActorTestKit)', () {
    late JsonCodecRegistry registry;
    late InMemoryNetwork network;
    late ActorTestKit serverKit;
    late ActorTestKit clientKit;
    late ActorNode serverNode;
    late ActorNode clientNode;

    Future<void> pumpNetwork() async {
      for (var i = 0; i < 4; i++) {
        clientKit.flush();
        await pumpEventQueue();
        serverKit.flush();
        await pumpEventQueue();
      }
      clientKit.flush();
      serverKit.flush();
    }

    setUp(() {
      registry = JsonCodecRegistry()
        ..register<_EchoReq>(
          TypeSerializer(
            typeKey: 'EchoReq',
            toJson: (m) => {'text': m.text},
            fromJson: (json) => _EchoReq(
              json['text'] as String,
              ActorRef<String>('placeholder'),
            ),
          ),
        )
        ..register<String>(
          TypeSerializer(
            typeKey: 'StringMsg',
            toJson: (v) => {'value': v},
            fromJson: (json) => json['value'] as String,
          ),
        );

      network = InMemoryNetwork();
      serverKit = ActorTestKit();
      clientKit = ActorTestKit();

      serverNode = ActorNode(
        system: serverKit.system,
        registry: registry,
        transport: InMemoryTransport(network: network),
      );
      clientNode = ActorNode(
        system: clientKit.system,
        registry: registry,
        transport: InMemoryTransport(network: network),
      );
    });

    tearDown(() async {
      await clientNode.close();
      await serverNode.close();
      clientKit.disposeAndVerify();
      serverKit.disposeAndVerify();
    });

    test(
      '1. During (Request-Reply): routes askAsync replies transparently via RequestMessage',
      () async {
        final endpoint = await serverNode.listen('inmem://server:0');

        final echoActor = serverKit.system.spawn<_EchoReq>('RemoteEcho', (ctx) {
          return Behavior((msg) {
            ctx.send(msg.replyTo, 'remote:${msg.text}');
            return Behavior.same();
          });
        });
        serverNode.expose('echo', echoActor);

        final remoteEcho = clientNode.remoteRef<_EchoReq, String>(
          endpoint,
          'echo',
        );

        final replyFuture = clientKit.system.askAsync<_EchoReq, String>(
          remoteEcho,
          (replyTo) => _EchoReq('hello_cluster', replyTo),
          timeout: const Duration(seconds: 5),
        );

        await pumpEventQueue();
        await pumpNetwork();

        expect(await replyFuture, 'remote:hello_cluster');
        // Only the persistent remote proxy remains active on clientSystem
        expect(clientKit.system.activeActorCount, 1);
      },
    );

    test(
      '2. During (Fire-and-Forget): delivers ordered stream to probe over transport',
      () async {
        final endpoint = await serverNode.listen('inmem://server:0');
        final collector = serverKit.createProbe<String>('Collector');
        serverNode.expose('collector', collector.ref);

        final remoteCollector = clientNode.remoteRef<String, void>(
          endpoint,
          'collector',
        );

        clientKit.system.send(remoteCollector, 'msg-1');
        clientKit.system.send(remoteCollector, 'msg-2');
        clientKit.system.send(remoteCollector, 'msg-3');

        await pumpEventQueue();
        await pumpNetwork();

        expect(collector.expectMessage<String>(), 'msg-1');
        expect(collector.expectMessage<String>(), 'msg-2');
        expect(collector.expectMessage<String>(), 'msg-3');
        collector.expectNoMessage();
      },
    );

    test(
      '3. Before: validates double listen, empty/duplicate expose paths, and terminated actors',
      () async {
        await serverNode.listen('inmem://server:0');

        await expectLater(
          () => serverNode.listen('inmem://server:0'),
          throwsStateError,
        );

        final probeA = serverKit.createProbe<String>('A');
        final probeB = serverKit.createProbe<String>('B');

        expect(() => serverNode.expose('   ', probeA.ref), throwsArgumentError);

        serverNode.expose('service', probeA.ref);
        expect(
          () => serverNode.expose('service', probeB.ref),
          throwsArgumentError,
        );

        serverKit.system.stop(probeB.ref);
        serverKit.flush();
        expect(() => serverNode.expose('dead', probeB.ref), throwsStateError);
      },
    );

    test(
      '4. During: triggers DeathWatch when remote endpoint is unreachable',
      () async {
        final watcher = clientKit.createProbe<String>('Watcher');
        final unreachableRef = clientNode.remoteRef<_EchoReq, String>(
          'inmem://missing:9999',
          'missing',
        );
        watcher.watch(unreachableRef);

        clientKit.system.send(
          unreachableRef,
          _EchoReq('ping', ActorRef<String>('unused')),
        );

        await pumpEventQueue();
        await pumpNetwork();

        watcher.expectTerminated(unreachableRef);
        expect(clientKit.system.activeActors.contains(unreachableRef), isFalse);
      },
    );

    test(
      '5. After: stopping exposed target actor unexposes path and cleans up InboundReplyBridge',
      () async {
        final endpoint = await serverNode.listen('inmem://server:0');
        var requestArrived = false;

        // Target actor receives request and stops itself without replying
        final flakyService =
            serverKit.system.spawn<_EchoReq>('FlakyService', (ctx) {
          return Behavior((msg) {
            requestArrived = true;
            return Behavior.stopped();
          });
        });
        serverNode.expose('flaky', flakyService);

        final remoteFlaky = clientNode.remoteRef<_EchoReq, String>(
          endpoint,
          'flaky',
        );

        final askFuture = clientKit.system.askAsync<_EchoReq, String>(
          remoteFlaky,
          (replyTo) => _EchoReq('drop_me', replyTo),
          timeout: const Duration(milliseconds: 100),
        );
        final assertTimeout = expectLater(
          askFuture,
          throwsA(isA<TimeoutException>()),
        );

        await pumpNetwork();
        expect(requestArrived, isTrue);

        // Advance virtual clock on client past askAsync timeout
        clientKit.advanceTime(const Duration(milliseconds: 100));
        await assertTimeout;

        // Server cleaned up both flakyService and its InboundReplyBridge (0 leaked actors)
        expect(serverKit.system.activeActorCount, 0);

        // Re-exposing the same path succeeds because old registration was removed automatically
        final replacement = serverKit.system
            .spawn<_EchoReq>('Replacement', (_) => Behavior.same());
        expect(() => serverNode.expose('flaky', replacement), returnsNormally);
      },
    );

    test(
      '6. After: closing ActorNode terminates active reply bridges and rejects further calls',
      () async {
        final endpoint = await serverNode.listen('inmem://server:0');
        final blackhole = serverKit.createProbe<_EchoReq>('Blackhole');
        serverNode.expose('blackhole', blackhole.ref);

        final remoteBlackhole = clientNode.remoteRef<_EchoReq, String>(
          endpoint,
          'blackhole',
        );

        final pendingAsk = clientKit.system.askAsync<_EchoReq, String>(
          remoteBlackhole,
          (replyTo) => _EchoReq('hang', replyTo),
          timeout: const Duration(seconds: 5),
        );
        final assertRejected = expectLater(pendingAsk, throwsStateError);

        await pumpEventQueue();
        await pumpNetwork();

        expect(blackhole.expectMessage<_EchoReq>().text, 'hang');
        // Active bridge + proxy exist before close()
        expect(clientKit.system.activeActorCount, greaterThanOrEqualTo(2));

        await clientNode.close();
        clientKit.flush();
        await assertRejected;
        expect(clientKit.system.activeActorCount, 0);

        expect(
          () => clientNode.remoteRef<_EchoReq, String>(
            endpoint,
            'blackhole',
          ),
          throwsStateError,
        );
      },
    );

    test(
      '7. During (Timeout): askAsync throws TimeoutException on virtual clock advance and cleans up RemoteReplyBridge',
      () async {
        final endpoint = await serverNode.listen('inmem://server:0');
        final silentProbe = serverKit.createProbe<_EchoReq>('Silent');
        serverNode.expose('silent', silentProbe.ref);

        final remoteSilent = clientNode.remoteRef<_EchoReq, String>(
          endpoint,
          'silent',
        );

        final askFuture = clientKit.system.askAsync<_EchoReq, String>(
          remoteSilent,
          (replyTo) => _EchoReq('slow_call', replyTo),
          timeout: const Duration(milliseconds: 100),
        );
        final assertTimeout = expectLater(
          askFuture,
          throwsA(isA<TimeoutException>()),
        );

        await pumpEventQueue();
        await pumpNetwork();

        expect(silentProbe.expectMessage<_EchoReq>().text, 'slow_call');
        // Bridge + AskTemp + proxy are active before timeout
        expect(clientKit.system.activeActorCount, 3);

        // Advance client virtual clock to trigger askAsync timeout deterministically
        clientKit.advanceTime(const Duration(milliseconds: 100));
        await assertTimeout;

        await pumpEventQueue();
        await pumpNetwork();
        // Both AskTemp and RemoteReplyBridge terminated; only proxy remains
        expect(clientKit.system.activeActorCount, 1);
      },
    );
  });
}
