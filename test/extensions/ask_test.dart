import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:test/test.dart';

void main() {
  group('Ask & Request pattern', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    test('1. system.request: successful reply and temp actor cleanup', () {
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          ctx.send(msg.replyTo, 'ok:${msg.cmd}');
          return Behavior.same();
        }),
      );

      String? result;
      Object? error;

      kit.system.request<_TestReq, String>(
        worker,
        (replyTo) => _TestReq('ping', replyTo),
        onDone: (res) => result = res,
        onError: (err, _) => error = err,
      );
      kit.flush();

      expect(result, 'ok:ping');
      expect(error, isNull);
      expect(kit.system.activeActorCount, 1);
    });

    test('2. system.request: fails with TimeoutException when target hangs',
        () {
      final silent = kit.system.spawn<_TestReq>(
        'Silent',
        (ctx) => Behavior((msg) => Behavior.same()),
      );

      String? result;
      Object? error;

      kit.system.request<_TestReq, String>(
        silent,
        (replyTo) => _TestReq('hang', replyTo),
        timeout: const Duration(milliseconds: 200),
        onDone: (res) => result = res,
        onError: (err, _) => error = err,
      );

      kit.advanceTime(const Duration(milliseconds: 200));

      expect(result, isNull);
      expect(error, isA<TimeoutException>());
      expect(kit.system.activeActorCount, 1);
    });

    test(
        '3. system.request: fails fast with StateError if target dies or crashes',
        () {
      final fragile = kit.system.spawn<_TestReq>(
        'Fragile',
        (ctx) => Behavior((msg) {
          if (msg.cmd == 'boom') {
            throw StateError('Crash');
          }
          return Behavior.same();
        }),
      );

      Object? error;
      kit.system.request<_TestReq, String>(
        fragile,
        (replyTo) => _TestReq('boom', replyTo),
        timeout: const Duration(seconds: 10),
        onDone: (_) {},
        onError: (err, _) => error = err,
      );
      kit.flush();

      expect(error, isA<StateError>());
      expect(kit.system.activeActorCount, 0);
    });

    test('4. system.request: catches synchronous exception in messageBuilder',
        () {
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) => Behavior.same()),
      );

      Object? error;
      kit.system.request<_TestReq, String>(
        worker,
        (replyTo) => throw ArgumentError('Bad builder input'),
        onDone: (_) {},
        onError: (err, _) => error = err,
      );
      kit.flush();

      expect(error, isA<ArgumentError>());
      expect(kit.system.activeActorCount, 1);
    });

    test('5. system.request: fails with StateError on unexpected reply type',
        () {
      final rogue = kit.system.spawn<_TestReq>(
        'Rogue',
        (ctx) => Behavior((msg) {
          final untypedRef = ActorRef<int>.castFrom(msg.replyTo);
          ctx.send(untypedRef, 42);
          return Behavior.same();
        }),
      );

      Object? error;
      kit.system.request<_TestReq, String>(
        rogue,
        (replyTo) => _TestReq('wrong_type', replyTo),
        onDone: (_) {},
        onError: (err, _) => error = err,
      );
      kit.flush();

      expect(
        error,
        isA<StateError>().having(
          (e) => e.message,
          'message',
          contains('Expected reply of type String'),
        ),
      );
      expect(kit.system.activeActorCount, 1);
    });

    test('6. system.askAsync: resolves Future on success and rejects on error',
        () async {
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          if (msg.cmd == 'ok') {
            ctx.send(msg.replyTo, 'future_ok');
          }
          return Behavior.same();
        }),
      );

      final okFuture = kit.system.askAsync<_TestReq, String>(
        worker,
        (replyTo) => _TestReq('ok', replyTo),
      );
      kit.flush();
      expect(await okFuture, 'future_ok');

      final failFuture = kit.system.askAsync<_TestReq, String>(
        worker,
        (replyTo) => _TestReq('hang', replyTo),
        timeout: const Duration(milliseconds: 50),
      );
      kit.advanceTime(const Duration(milliseconds: 50));
      await expectLater(failFuture, throwsA(isA<TimeoutException>()));
    });

    test(
        '7. ActorContext.ask: delivers mapped reply to parent and aborts if parent stops',
        () {
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          if (msg.cmd == 'fast') {
            ctx.send(msg.replyTo, 'child_ok');
          }
          return Behavior.same();
        }),
      );

      final receivedByParent = <String>[];

      final parent = kit.system.spawn<String>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'start_fast') {
            ctx.ask<_TestReq, String>(
              target: worker,
              messageBuilder: (replyTo) => _TestReq('fast', replyTo),
              onSuccess: (res) => 'got:$res',
              onError: (err, _) => 'err:$err',
            );
          } else if (msg == 'start_hang_and_die') {
            ctx.ask<_TestReq, String>(
              target: worker,
              messageBuilder: (replyTo) => _TestReq('hang', replyTo),
              timeout: const Duration(seconds: 10),
              onSuccess: (res) => 'got:$res',
              onError: (err, _) => 'err:$err',
            );
            return Behavior.stopped();
          } else {
            receivedByParent.add(msg);
          }
          return Behavior.same();
        }),
      );

      kit.system.send(parent, 'start_fast');
      kit.flush();
      expect(receivedByParent, ['got:child_ok']);
      expect(kit.system.activeActorCount, 2);

      kit.system.send(parent, 'start_hang_and_die');
      kit.flush();
      expect(kit.system.activeActorCount, 1);
    });

    test('8. Concurrent asks to the same target isolate replies cleanly',
        () async {
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          ctx.send(msg.replyTo, 'reply:${msg.cmd}');
          return Behavior.same();
        }),
      );

      final f1 = kit.system.askAsync<_TestReq, String>(
        worker,
        (replyTo) => _TestReq('first', replyTo),
      );
      final f2 = kit.system.askAsync<_TestReq, String>(
        worker,
        (replyTo) => _TestReq('second', replyTo),
      );
      final f3 = kit.system.askAsync<_TestReq, String>(
        worker,
        (replyTo) => _TestReq('third', replyTo),
      );

      kit.flush();

      expect(await Future.wait([f1, f2, f3]), [
        'reply:first',
        'reply:second',
        'reply:third',
      ]);
      expect(kit.system.activeActorCount, 1);
    });
  });
}

final class _TestReq implements RequestMessage<_TestReq> {
  final String cmd;

  @override
  final ActorRef<String> replyTo;

  _TestReq(this.cmd, this.replyTo);

  @override
  _TestReq withReplyTo(ActorRef<Object?> replyTo) =>
      _TestReq(cmd, replyTo.castTo());
}
