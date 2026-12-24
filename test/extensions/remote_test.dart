import 'dart:async';
import 'dart:io';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/json_file_journal.dart';
import 'package:actor_runtime/extensions/remote.dart';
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
  group('ActorNode (Before / During / After)', () {
    late JsonCodecRegistry registry;
    late ActorSystem serverSystem;
    late ActorSystem clientSystem;
    late ActorNode serverNode;
    late ActorNode clientNode;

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

      serverSystem = ActorSystem();
      clientSystem = ActorSystem();
      serverNode = ActorNode(system: serverSystem, registry: registry);
      clientNode = ActorNode(system: clientSystem, registry: registry);
    });

    tearDown(() async {
      await clientNode.close();
      await serverNode.close();
      clientSystem.terminateAll();
      serverSystem.terminateAll();
      expect(clientSystem.activeActorCount, 0);
      expect(serverSystem.activeActorCount, 0);
    });

    test(
        '1. During (Request-Reply): routes askAsync replies transparently via RequestMessage',
        () async {
      final port = await serverNode.bind(address: InternetAddress.loopbackIPv4);

      final echoActor = serverSystem.spawn<_EchoReq>('RemoteEcho', (ctx) {
        return Behavior((msg) {
          ctx.send(msg.replyTo, 'remote:${msg.text}');
          return Behavior.same();
        });
      });
      serverNode.expose('echo', echoActor);

      // No manual extractReplyTo needed — RequestMessage is detected automatically
      final remoteEcho = clientNode.remoteRef<_EchoReq, String>(
        'ws://${InternetAddress.loopbackIPv4.address}:$port',
        'echo',
      );

      final reply = await clientSystem.askAsync<_EchoReq, String>(
        remoteEcho,
        (replyTo) => _EchoReq('hello_cluster', replyTo),
        timeout: const Duration(seconds: 5),
      );

      expect(reply, 'remote:hello_cluster');
      // Outbound reply bridge cleaned itself up after delivering the response
      expect(clientSystem.activeActorCount, 1);
    });

    test('2. During (Fire-and-Forget): delivers ordered stream over WebSocket',
        () async {
      final port = await serverNode.bind(address: InternetAddress.loopbackIPv4);
      final received = <String>[];
      final allArrived = Completer<void>();

      final collector = serverSystem.spawn<String>('Collector', (ctx) {
        return Behavior((msg) {
          received.add(msg);
          if (received.length == 3 && !allArrived.isCompleted) {
            allArrived.complete();
          }
          return Behavior.same();
        });
      });
      serverNode.expose('collector', collector);

      final remoteCollector = clientNode.remoteRef<String, void>(
        'ws://${InternetAddress.loopbackIPv4.address}:$port',
        'collector',
      );

      clientSystem.send(remoteCollector, 'msg-1');
      clientSystem.send(remoteCollector, 'msg-2');
      clientSystem.send(remoteCollector, 'msg-3');

      await allArrived.future.timeout(const Duration(seconds: 5));
      expect(received, ['msg-1', 'msg-2', 'msg-3']);
    });

    test(
        '3. Before: validates double bind, empty/duplicate expose paths, and terminated actors',
        () async {
      await serverNode.bind(address: InternetAddress.loopbackIPv4);

      await expectLater(
        () => serverNode.bind(address: InternetAddress.loopbackIPv4),
        throwsStateError,
      );

      final actorA = serverSystem.spawn<String>('A', (_) => Behavior.same());
      final actorB = serverSystem.spawn<String>('B', (_) => Behavior.same());

      expect(() => serverNode.expose('   ', actorA), throwsArgumentError);

      serverNode.expose('service', actorA);
      expect(() => serverNode.expose('service', actorB), throwsArgumentError);

      serverSystem.stop(actorB);
      expect(() => serverNode.expose('dead', actorB), throwsStateError);
    });
    test(
        '4. During: triggers DeathWatch with Crashed when remote endpoint is unreachable',
        () async {
      final terminatedSignal = Completer<ActorTerminated<_EchoReq>>();

      final unreachableRef = clientNode.remoteRef<_EchoReq, String>(
        'ws://${InternetAddress.loopbackIPv4.address}:1',
        'missing',
      );

      final watcher = clientSystem.spawn<ActorTerminated<_EchoReq>>(
        'Watcher',
        (ctx) => Behavior((signal) {
          if (!terminatedSignal.isCompleted) {
            terminatedSignal.complete(signal);
          }
          return Behavior.stopped();
        }),
      );

      clientSystem.watch<ActorTerminated<_EchoReq>, _EchoReq>(
        watcher: watcher,
        target: unreachableRef,
        onTerminated: (signal) => signal,
      );

      clientSystem.send(
        unreachableRef,
        _EchoReq('ping', ActorRef<String>('unused')),
      );

      final signal =
          await terminatedSignal.future.timeout(const Duration(seconds: 5));
      expect(signal.reason, isA<Crashed>());
      expect(clientSystem.activeActors.contains(unreachableRef), isFalse);
    });

    test(
        '5. After: stopping exposed target actor unexposes path and cleans up InboundReplyBridge',
        () async {
      final port = await serverNode.bind(address: InternetAddress.loopbackIPv4);
      final requestArrived = Completer<void>();

      // Target actor receives request and stops itself without replying
      final flakyService = serverSystem.spawn<_EchoReq>('FlakyService', (ctx) {
        return Behavior((msg) {
          if (!requestArrived.isCompleted) {
            requestArrived.complete();
          }
          return Behavior.stopped();
        });
      });
      serverNode.expose('flaky', flakyService);

      final remoteFlaky = clientNode.remoteRef<_EchoReq, String>(
        'ws://${InternetAddress.loopbackIPv4.address}:$port',
        'flaky',
      );

      // Fire request with short client timeout; server actor crashes/stops mid-flight
      final askFuture = clientSystem.askAsync<_EchoReq, String>(
        remoteFlaky,
        (replyTo) => _EchoReq('drop_me', replyTo),
        timeout: const Duration(milliseconds: 80),
      );

      await requestArrived.future.timeout(const Duration(seconds: 5));
      await expectLater(askFuture, throwsA(isA<TimeoutException>()));

      // Server cleaned up both flakyService and its InboundReplyBridge (0 leaked actors)
      expect(serverSystem.activeActorCount, 0);

      // Re-exposing the same path succeeds because old registration was removed automatically
      final replacement =
          serverSystem.spawn<_EchoReq>('Replacement', (_) => Behavior.same());
      expect(() => serverNode.expose('flaky', replacement), returnsNormally);
    });

    test(
        '6. After: closing ActorNode terminates active reply bridges and rejects further calls',
        () async {
      final port = await serverNode.bind(address: InternetAddress.loopbackIPv4);
      final reqReceived = Completer<void>();

      // Server actor intentionally never replies so bridge remains active until close()
      final blackhole = serverSystem.spawn<_EchoReq>('Blackhole', (ctx) {
        return Behavior((_) {
          if (!reqReceived.isCompleted) {
            reqReceived.complete();
          }
          return Behavior.same();
        });
      });
      serverNode.expose('blackhole', blackhole);

      final remoteBlackhole = clientNode.remoteRef<_EchoReq, String>(
        'ws://${InternetAddress.loopbackIPv4.address}:$port',
        'blackhole',
        replyTimeout: const Duration(seconds: 5),
      );

      final pendingAsk = clientSystem.askAsync<_EchoReq, String>(
        remoteBlackhole,
        (replyTo) => _EchoReq('hang', replyTo),
        timeout: const Duration(seconds: 5),
      );
      final assertRejected = expectLater(pendingAsk, throwsStateError);

      await reqReceived.future.timeout(const Duration(seconds: 5));
      // Active bridge + proxy exist before close()
      expect(clientSystem.activeActorCount, greaterThanOrEqualTo(2));

      await clientNode.close();
      await assertRejected;
      expect(clientSystem.activeActorCount, 0);

      expect(
        () => clientNode.remoteRef<_EchoReq, String>(
          'ws://${InternetAddress.loopbackIPv4.address}:$port',
          'blackhole',
        ),
        throwsStateError,
      );
    });
  });
}
