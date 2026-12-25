import 'dart:async';
import 'dart:io';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/json_file_journal.dart';
import 'package:actor_runtime/extensions/remote.dart';

sealed class GreeterMsg implements RequestMessage<GreeterMsg> {
  const GreeterMsg();
}

final class _DelayedReply extends GreeterMsg {
  final String text;
  @override
  final ActorRef<String> replyTo;

  const _DelayedReply(this.text, this.replyTo);

  @override
  _DelayedReply withReplyTo(ActorRef<Object?> newReplyTo) =>
      _DelayedReply(text, newReplyTo.castTo());
}

final class Greet extends GreeterMsg {
  final String name;

  @override
  final ActorRef<String> replyTo;

  const Greet(this.name, this.replyTo);

  @override
  Greet withReplyTo(ActorRef<Object?> newReplyTo) =>
      Greet(name, newReplyTo.castTo());
}

Future<void> main() async {
  // 1. Register shared JSON codecs on both nodes
  final registry = JsonCodecRegistry()
    ..register<Greet>(
      TypeSerializer(
        typeKey: 'Greet',
        toJson: (m) => {'name': m.name},
        fromJson: (json) => Greet(
          json['name'] as String,
          ActorRef<String>('placeholder'),
        ),
      ),
    )
    ..register<String>(
      TypeSerializer(
        typeKey: 'StringReply',
        toJson: (v) => {'value': v},
        fromJson: (json) => json['value'] as String,
      ),
    );

  // 2. Start Server Node and expose a local Greeter actor
  final serverSystem = ActorSystem(onLog: (l) => print('[Server] $l'));
  final serverNode = ActorNode(system: serverSystem, registry: registry);
  final port = await serverNode.bind(address: InternetAddress.loopbackIPv4);

  final greeter = serverSystem.spawn<GreeterMsg>('Greeter', (ctx) {
    return Behavior((msg) {
      switch (msg) {
        case Greet(:final name, :final replyTo):
          ctx.scheduleSelf(
            _DelayedReply('Hello, $name! (from port $port)', replyTo),
            const Duration(seconds: 2),
          );
          return Behavior.same();

        case _DelayedReply(:final text, :final replyTo):
          ctx.send(replyTo, text);
          return Behavior.same();
      }
    });
  });
  serverNode.expose('greeter', greeter);

  // 3. Connect Client Node and obtain a transparent proxy ActorRef
  final clientSystem = ActorSystem(onLog: (l) => print('[Client] $l'));
  final clientNode = ActorNode(system: clientSystem, registry: registry);

  final remoteGreeter = clientNode.remoteRef<GreeterMsg, String>(
    'ws://${InternetAddress.loopbackIPv4.address}:$port',
    'greeter',
  );

  // 4. Send a transparent request-reply over WebSocket using standard askAsync
  final reply = await clientSystem.askAsync<GreeterMsg, String>(
    remoteGreeter,
    (replyTo) => Greet('Alice', replyTo),
  );
  print('Remote reply: $reply');

  // 5. Send a request with an explicit timeout and handle TimeoutException
  try {
    final timedReply = await clientSystem.askAsync<GreeterMsg, String>(
      remoteGreeter,
      (replyTo) => Greet('Bob', replyTo),
      timeout: const Duration(seconds: 1),
    );
    print('Remote reply: $timedReply');
  } on TimeoutException catch (e) {
    print('Remote request timed out: $e');
  }

  // 6. Clean shutdown
  await clientNode.close();
  await serverNode.close();
  clientSystem.terminateAll();
  serverSystem.terminateAll();
}
