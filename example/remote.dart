import 'dart:async';
import 'dart:io';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/in_memory_transport.dart';
import 'package:actor_runtime/extensions/json_file_journal.dart';
import 'package:actor_runtime/extensions/remote_node.dart';
import 'package:actor_runtime/extensions/remote_transport.dart';
import 'package:actor_runtime/extensions/websocket_transport.dart';

sealed class GreeterMsg implements RequestMessage<GreeterMsg> {
  const GreeterMsg();
}

final class Greet extends GreeterMsg {
  final String name;
  final Duration delay;

  @override
  final ActorRef<String> replyTo;

  const Greet(
    this.name,
    this.replyTo, {
    this.delay = Duration.zero,
  });

  @override
  Greet withReplyTo(ActorRef<Object?> newReplyTo) => Greet(
        name,
        newReplyTo.castTo<String>(),
        delay: delay,
      );
}

final class _SendDelayedReply extends GreeterMsg {
  final String text;

  @override
  final ActorRef<String> replyTo;

  const _SendDelayedReply(this.text, this.replyTo);

  @override
  _SendDelayedReply withReplyTo(ActorRef<Object?> newReplyTo) =>
      _SendDelayedReply(text, newReplyTo.castTo<String>());
}

JsonCodecRegistry _buildRegistry() {
  return JsonCodecRegistry()
    ..register<Greet>(
      TypeSerializer<Greet>(
        typeKey: 'Greet',
        toJson: (msg) => {
          'name': msg.name,
          'delayMs': msg.delay.inMilliseconds,
        },
        fromJson: (json) => Greet(
          json['name'] as String,
          ActorRef<String>('placeholder'),
          delay: Duration(milliseconds: (json['delayMs'] as int?) ?? 0),
        ),
      ),
    )
    ..register<String>(
      TypeSerializer<String>(
        typeKey: 'String',
        toJson: (value) => {'value': value},
        fromJson: (json) => json['value'] as String,
      ),
    );
}

Future<void> _runScenario({
  required String label,
  required RemoteTransport serverTransport,
  required RemoteTransport clientTransport,
  required String bindEndpoint,
  required String Function(String bound) toClientUrl,
}) async {
  print('=== $label ===');
  final registry = _buildRegistry();
  final serverSystem = ActorSystem(onLog: (msg) => print('[Server] $msg'));
  final clientSystem = ActorSystem(onLog: (msg) => print('[Client] $msg'));

  final serverNode = ActorNode(
    system: serverSystem,
    registry: registry,
    transport: serverTransport,
  );
  final bound = await serverNode.listen(bindEndpoint);
  final targetUrl = toClientUrl(bound);

  final greeter = serverSystem.spawn<GreeterMsg>('Greeter', (ctx) {
    return Behavior((msg) {
      switch (msg) {
        case Greet(:final name, :final delay, :final replyTo):
          final text = 'Hello, $name! (from $bound)';
          if (delay > Duration.zero) {
            ctx.scheduleSelf(_SendDelayedReply(text, replyTo), delay);
          } else {
            ctx.send(replyTo, text);
          }
          return Behavior.same();

        case _SendDelayedReply(:final text, :final replyTo):
          ctx.send(replyTo, text);
          return Behavior.same();
      }
    });
  });
  serverNode.expose('greeter', greeter);

  final clientNode = ActorNode(
    system: clientSystem,
    registry: registry,
    transport: clientTransport,
  );
  final remoteGreeter = clientNode.remoteRef<GreeterMsg, String>(
    targetUrl,
    'greeter',
  );

  // 1. Standard request-reply
  final reply = await clientSystem.askAsync<GreeterMsg, String>(
    remoteGreeter,
    (replyTo) => Greet('Alice', replyTo),
  );
  print('Remote reply: $reply');

  // 2. Request with caller-side timeout
  try {
    await clientSystem.askAsync<GreeterMsg, String>(
      remoteGreeter,
      (replyTo) => Greet('Bob', replyTo, delay: const Duration(seconds: 3)),
      timeout: const Duration(milliseconds: 200),
    );
  } on TimeoutException catch (e) {
    print('Remote request timed out: $e');
  }

  await clientNode.close();
  await serverNode.close();
  clientSystem.terminateAll();
  serverSystem.terminateAll();
}

Future<void> main() async {
  // Step 1: Run over pure-Dart InMemoryTransport (no OS ports required)
  final virtualNet = InMemoryNetwork();

  await _runScenario(
    label: 'Step 1: InMemoryTransport',
    serverTransport: InMemoryTransport(network: virtualNet),
    clientTransport: InMemoryTransport(network: virtualNet),
    bindEndpoint: 'inmem://greeter-host:0',
    toClientUrl: (bound) => bound,
  );

  print('');

  // Step 2: Run the exact same actor code over real WebSocketTransport
  await _runScenario(
    label: 'Step 2: WebSocketTransport',
    serverTransport: WebSocketTransport(),
    clientTransport: WebSocketTransport(),
    bindEndpoint: '${InternetAddress.loopbackIPv4.address}:0',
    toClientUrl: (bound) => 'ws://$bound',
  );
}
