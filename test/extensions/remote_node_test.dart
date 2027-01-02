import 'dart:async';
import 'dart:convert';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/remote.dart';
import 'package:actor_runtime/extensions/type_registry.dart';
import 'package:test/test.dart';

void main() {
  group('ActorNode (Before / During / After via ActorTestKit)', () {
    late TypeRegistry registry;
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
      registry = TypeRegistry();
      registry.register<_EchoReq>(
        TypedSerializer(
          typeKey: 'EchoReq',
          toJson: (m) => {'text': m.text},
          fromJson: (json) => _EchoReq(
            json['text'] as String,
          ),
        ),
      );
      registry.register<_VoidPing>(
        TypedSerializer(
          typeKey: 'VoidPing',
          toJson: (_) => const <String, Object?>{},
          fromJson: (_) => _VoidPing(),
        ),
      );
      registry.register<_MixedEchoReq>(
        TypedSerializer(
          typeKey: 'MixedEchoReq',
          toJson: (m) => {'text': m.text},
          fromJson: (json) => _MixedEchoReq(
            json['text'] as String,
          ),
        ),
      );

      network = InMemoryNetwork();
      serverKit = ActorTestKit();
      clientKit = ActorTestKit();

      serverNode = ActorNode(
          system: serverKit.system,
          registry: registry,
          transport: InMemoryTransport(
            network: network,
            scheduler: serverKit.scheduler,
          ),
          codec: JsonCodec());
      clientNode = ActorNode(
          system: clientKit.system,
          registry: registry,
          transport: InMemoryTransport(
            network: network,
            scheduler: serverKit.scheduler,
          ),
          codec: JsonCodec());
    });

    tearDown(() async {
      await clientNode.close();
      await serverNode.close();
      clientKit.disposeAndVerify();
      serverKit.disposeAndVerify();
    });

    test(
      '1. During (Request-Reply): routes askAsync replies transparently via MessageEnvelope',
      () async {
        final endpoint = await serverNode.listen('inmem://server:0');

        final echoActor = serverKit.system.spawn<_EchoReq>('RemoteEcho', (ctx) {
          return Behavior((msg) {
            final env = ctx.envelope;
            env.reply(msg, 'remote:${msg.text}');

            return Behavior.same();
          });
        });
        serverNode.expose('echo', echoActor);

        final remoteEcho = clientNode.remoteRef<_EchoReq>(
          endpoint,
          'echo',
        );

        final replyFuture = clientKit.system.askAsync<_EchoReq, String>(
          remoteEcho,
          _EchoReq('hello_cluster'),
          timeout: const Duration(seconds: 5),
        );

        await pumpEventQueue();
        await pumpNetwork();

        expect(await replyFuture, 'remote:hello_cluster');
        // Only the persistent remote proxy remains active on clientSystem
        expect(clientKit.system.activeActors, contains(remoteEcho));
        expect(
          clientKit.system.activeActors
              .where((a) => a.name.startsWith('RemoteReplyBridge')),
          isEmpty,
        );
      },
    );

    test(
      '2. During (Fire-and-Forget): delivers ordered stream to probe over transport',
      () async {
        final endpoint = await serverNode.listen('inmem://server:0');
        final collector = serverKit.createProbe<String>('Collector');
        serverNode.expose('collector', collector.ref);

        final remoteCollector = clientNode.remoteRef<String>(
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
        final unreachableRef = clientNode.remoteRef<_EchoReq>(
          'inmem://missing:9999',
          'missing',
        );
        watcher.watch(unreachableRef);

        final expectation = expectLater(
          clientKit.system.askAsync<_EchoReq, String>(
            unreachableRef,
            _EchoReq('ping'),
            timeout: Duration(seconds: 5),
          ),
          throwsStateError,
        );

        await pumpEventQueue();
        await pumpNetwork();
        await expectation;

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

        final remoteFlaky = clientNode.remoteRef<_EchoReq>(
          endpoint,
          'flaky',
        );

        final askFuture = clientKit.system.askAsync(
          remoteFlaky,
          _EchoReq('drop_me'),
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
        expect(serverKit.system.activeActors, isNot(contains(flakyService)));
        expect(
          serverKit.system.activeActors
              .where((a) => a.name.startsWith('InboundReplyBridge')),
          isEmpty,
        );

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

        final remoteBlackhole = clientNode.remoteRef<_EchoReq>(
          endpoint,
          'blackhole',
        );

        final pendingAsk = clientKit.system.askAsync(
          remoteBlackhole,
          _EchoReq('hang'),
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
          () => clientNode.remoteRef<_EchoReq>(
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

        final remoteSilent = clientNode.remoteRef<_EchoReq>(
          endpoint,
          'silent',
        );

        final askFuture = clientKit.system.askAsync(
          remoteSilent,
          _EchoReq('slow_call'),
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
        // Advance client virtual clock to trigger askAsync timeout deterministically
        expect(
          clientKit.system.activeActors
              .where((a) => a.name.startsWith('RemoteReplyBridge')),
          isNotEmpty,
        );

        clientKit.advanceTime(const Duration(milliseconds: 100));
        await assertTimeout;

        await pumpEventQueue();
        await pumpNetwork();
        // Both AskTemp and RemoteReplyBridge terminated; only proxy remains
        expect(clientKit.system.activeActors, contains(remoteSilent));
        expect(
          clientKit.system.activeActors
              .where((a) => a.name.startsWith('RemoteReplyBridge')),
          isEmpty,
        );
      },
    );

    test(
      '8. During (Simulated Latency): askAsync respects transport network latency along virtual clock',
      () async {
        final sharedClock = VirtualTimeScheduler();
        final slowNetwork = InMemoryNetwork();
        final slowServerSystem = ActorSystem(scheduler: sharedClock);
        final slowClientSystem = ActorSystem(scheduler: sharedClock);

        final slowServerNode = ActorNode(
          system: slowServerSystem,
          registry: registry,
          transport: InMemoryTransport(
            network: slowNetwork,
            scheduler: slowServerSystem.scheduler,
            latency: const Duration(milliseconds: 40),
          ),
          codec: JsonCodec(),
        );
        final slowClientNode = ActorNode(
          system: slowClientSystem,
          registry: registry,
          transport: InMemoryTransport(
            network: slowNetwork,
            scheduler: slowClientSystem.scheduler,
            latency: const Duration(milliseconds: 40),
          ),
          codec: JsonCodec(),
        );

        addTearDown(() async {
          await slowClientNode.close();
          await slowServerNode.close();
          slowClientSystem.terminateAll();
          slowServerSystem.terminateAll();
        });

        final endpoint = await slowServerNode.listen('inmem://slow:0');
        final echoActor = slowServerSystem.spawn<_EchoReq>(
          'SlowEcho',
          (ctx) => Behavior((msg) {
            final env = ctx.envelope;
            env.reply(msg, 'delayed:${msg.text}');
            return Behavior.same();
          }),
        );
        slowServerNode.expose('echo', echoActor);

        final remoteEcho = slowClientNode.remoteRef<_EchoReq>(
          endpoint,
          'echo',
        );

        var resolved = false;
        String? replyValue;
        unawaited(
          slowClientSystem
              .askAsync(
            remoteEcho,
            _EchoReq('ping'),
            timeout: const Duration(seconds: 5),
          )
              .then((value) {
            resolved = true;
            replyValue = value;
          }),
        );

        // Flush local spawn/send and let async transport.connect() finish
        sharedClock.advanceTime(Duration.zero);
        await pumpEventQueue();

        // Request transit (40ms): reaches server, not replied yet
        sharedClock.advanceTime(const Duration(milliseconds: 40));
        expect(resolved, isFalse);

        // Reply transit (40ms): reaches client and resolves askAsync
        sharedClock.advanceTime(const Duration(milliseconds: 40));
        await pumpEventQueue();

        expect(resolved, isTrue);
        expect(replyValue, 'delayed:ping');
      },
    );

    test(
      '9. After: system.terminateAll() automatically closes bound ActorNode and rejects further operations',
      () async {
        final endpoint = await serverNode.listen('inmem://server:0');
        final probe = serverKit.createProbe<String>('Probe');
        serverNode.expose('probe', probe.ref);

        serverKit.system.terminateAll();
        serverKit.flush();
        await pumpEventQueue();

        expect(serverKit.system.activeActorCount, 0);
        expect(
          () => serverNode.listen('inmem://other:0'),
          throwsStateError,
        );
        expect(
          () => serverNode.remoteRef<String>(endpoint, 'probe'),
          throwsStateError,
        );
      },
    );

    test(
      '10. During (Business Error): propagates replyError over transport as ActorException without crashing target',
      () async {
        final endpoint = await serverNode.listen('inmem://server:0');

        final validatorActor =
            serverKit.system.spawn<_EchoReq>('ValidatorService', (ctx) {
          return Behavior((msg) {
            final env = ctx.envelope;
            if (msg.text.trim().isEmpty) {
              env.replyError(msg, ArgumentError('Text must not be empty'));
              return Behavior.same();
            }
            env.reply(msg, 'ok:${msg.text}');
            return Behavior.same();
          });
        });
        serverNode.expose('validator', validatorActor);

        final remoteValidator = clientNode.remoteRef<_EchoReq>(
          endpoint,
          'validator',
        );

        final errorFuture = clientKit.system.askAsync<_EchoReq, String>(
          remoteValidator,
          _EchoReq('   '),
          timeout: const Duration(seconds: 5),
        );
        final assertError = expectLater(
          errorFuture,
          throwsA(
            isA<ActorException>().having(
              (e) => e.message,
              'message',
              contains('Text must not be empty'),
            ),
          ),
        );

        await pumpEventQueue();
        await pumpNetwork();
        await assertError;

        // Server actor remains alive and serves subsequent valid requests
        final validFuture = clientKit.system.askAsync<_EchoReq, String>(
          remoteValidator,
          _EchoReq('alice'),
          timeout: const Duration(seconds: 5),
        );
        await pumpEventQueue();
        await pumpNetwork();

        expect(await validFuture, 'ok:alice');
        expect(serverKit.system.activeActors, contains(validatorActor));
        expect(
          clientKit.system.activeActors
              .where((a) => a.name.startsWith('RemoteReplyBridge')),
          isEmpty,
        );
      },
    );

    test(
      '11. During (ActorContext.ask & null reply): supports actor-to-actor ask with void/null replies and replyError',
      () async {
        final endpoint = await serverNode.listen('inmem://server:0');

        final serviceActor =
            serverKit.system.spawn<_MixedMsg>('MixedService', (ctx) {
          return Behavior((msg) {
            final env = ctx.envelope;
            switch (msg) {
              case _VoidPing():
                env.reply(msg, null);
              case _MixedEchoReq(:final text):
                if (text == 'fail') {
                  env.replyError(msg, StateError('Rejected over network'));
                } else {
                  env.reply(msg, 'echo:$text');
                }
            }
            return Behavior.same();
          });
        });

        serverNode.expose('mixed', serviceActor);

        final remoteService =
            clientNode.remoteRef<_MixedMsg>(endpoint, 'mixed');

        final events = <Object?>[];
        final caller = clientKit.system.spawn<_CallerCmd>(
          'ClientCaller',
          (ctx) => Behavior((cmd) {
            switch (cmd) {
              case _CallerCmd.start:
                ctx.ask(
                  remoteService,
                  _VoidPing(),
                  timeout: const Duration(seconds: 5),
                  onDone: (_) {
                    events.add('void_ok');
                    ctx.ask(
                      remoteService,
                      _MixedEchoReq('fail'),
                      timeout: const Duration(seconds: 5),
                      onDone: (_) => events.add('unexpected'),
                      onError: (err, _) => events.add(err),
                    );
                  },
                  onError: (err, _) => events.add(err),
                );
            }
            return Behavior.same();
          }),
        );

        clientKit.system.send(caller, _CallerCmd.start);
        await pumpEventQueue();
        await pumpNetwork();
        await pumpEventQueue();
        await pumpNetwork();

        expect(events, hasLength(2));
        expect(events[0], 'void_ok');
        expect(
          events[1],
          isA<ActorException>().having(
            (e) => e.message,
            'message',
            contains('Rejected over network'),
          ),
        );
      },
    );
  });
}

final class _EchoReq implements Ask<_EchoReq, String> {
  final String text;

  _EchoReq(this.text);
}

sealed class _MixedMsg {}

final class _VoidPing extends _MixedMsg implements Ask<_MixedMsg, void> {
  _VoidPing();
}

final class _MixedEchoReq extends _MixedMsg implements Ask<_MixedMsg, String> {
  final String text;

  _MixedEchoReq(this.text);
}

enum _CallerCmd { start }
