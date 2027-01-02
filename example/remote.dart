import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/remote.dart';
import 'package:actor_runtime/extensions/type_registry.dart';
import 'package:actor_runtime/extensions/websocket_transport.dart';

sealed class GreeterMsg {}

final class Greet extends GreeterMsg implements Ask<GreeterMsg, String> {
  final String name;
  final Duration delay;

  Greet(
    this.name, {
    this.delay = Duration.zero,
  });
}

final class _SendDelayedReply extends GreeterMsg {
  final String text;
  final Greet request;

  _SendDelayedReply(this.text, this.request);
}

TypeRegistry _buildRegistry() {
  return TypeRegistry()
    ..register<Greet>(
      TypedSerializer<Greet>(
        typeKey: 'Greet',
        toJson: (msg) => {
          'name': msg.name,
          'delayMs': msg.delay.inMilliseconds,
        },
        fromJson: (json) => Greet(
          json['name'] as String,
          delay: Duration(milliseconds: (json['delayMs'] as int?) ?? 0),
        ),
      ),
    );
}

Future<void> _runScenario({
  required String label,
  required RemoteTransport serverTransport,
  required RemoteTransport clientTransport,
  required Codec<Object?, Object?> codec,
  required String bindEndpoint,
  required String Function(String bound) toClientUrl,
}) async {
  print('=== $label ===');
  final registry = _buildRegistry();
  final serverSystem = ActorSystem();
  final clientSystem = ActorSystem();
  serverSystem.logger.listen((msg) => print('[Server] $msg'));
  clientSystem.logger.listen((msg) => print('[Client] $msg'));

  final serverNode = ActorNode(
    system: serverSystem,
    registry: registry,
    transport: serverTransport,
    codec: codec,
  );
  final bound = await serverNode.listen(bindEndpoint);
  final targetUrl = toClientUrl(bound);

  final greeter = serverSystem.spawn<GreeterMsg>('Greeter', (ctx) {
    return Behavior((msg) {
      final env = ctx.envelope;
      switch (msg) {
        case Greet(:final name, :final delay):
          final text = 'Hello, $name! (from $bound)';
          if (name.trim().isEmpty) {
            env.replyError(msg, ArgumentError('Name must not be empty'));
            return Behavior.same();
          }
          if (delay > Duration.zero) {
            ctx.scheduleSelf(_SendDelayedReply(text, msg), delay);
          } else {
            env.reply(msg, text);
          }
          return Behavior.same();

        case _SendDelayedReply(:final text, :final request):
          env.reply(request, text);
          return Behavior.same();
      }
    });
  });
  serverNode.expose('greeter', greeter);

  final clientNode = ActorNode(
    system: clientSystem,
    registry: registry,
    transport: clientTransport,
    codec: codec,
  );
  final remoteGreeter = clientNode.remoteRef<GreeterMsg>(
    targetUrl,
    'greeter',
  );

  // 1. Standard request-reply
  final reply = await clientSystem.askAsync(
    remoteGreeter,
    Greet('Alice'),
    timeout: const Duration(seconds: 5),
  );
  print('Remote reply: $reply');

  // 2. Request with caller-side timeout
  try {
    await clientSystem.askAsync(
      remoteGreeter,
      Greet('Bob', delay: const Duration(seconds: 3)),
      timeout: const Duration(milliseconds: 200),
    );
  } on TimeoutException catch (e) {
    print('Remote request timed out: $e');
  }

  // 3. Request failing with a typed business error via replyError
  try {
    await clientSystem.askAsync(
      remoteGreeter,
      Greet('   '),
      timeout: const Duration(seconds: 5),
    );
  } on ActorException catch (err) {
    print('Remote business error: $err');
  }

  await Future<void>.delayed(const Duration(milliseconds: 200));

  await clientNode.close();
  await serverNode.close();

  await Future<void>.delayed(const Duration(milliseconds: 200));
  clientSystem.terminateAll();
  serverSystem.terminateAll();
}

Future<void> main() async {
  // Step 1: Run over pure-Dart InMemoryTransport with JSON text codec
  final virtualNet = InMemoryNetwork();

  await _runScenario(
    label: 'Step 1: InMemoryTransport (JSON String)',
    serverTransport: InMemoryTransport(network: virtualNet),
    clientTransport: InMemoryTransport(network: virtualNet),
    codec: json,
    bindEndpoint: 'inmem://greeter-host:0',
    toClientUrl: (bound) => bound,
  );

  print('');

  // Step 2: Run over real WebSocketTransport with binary codec (List<int>)
  await _runScenario(
    label: 'Step 2: WebSocketTransport (Binary UTF-8 JSON)',
    serverTransport: WebSocketTransport(),
    clientTransport: WebSocketTransport(),
    codec: json.fuse(utf8),
    bindEndpoint: '${InternetAddress.loopbackIPv4.address}:0',
    toClientUrl: (bound) => 'ws://$bound',
  );
}
