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

    test('1. system.ask: successful reply and temp actor cleanup', () {
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          msg.reply(ctx, 'ok:${msg.cmd}');
          return Behavior.same();
        }),
      );

      String? result;
      Object? error;

      kit.system.ask<_TestReq, String>(
        worker,
        _TestReq('ping'),
        onDone: (res) => result = res,
        onError: (err, _) => error = err,
      );
      kit.flush();

      expect(result, 'ok:ping');
      expect(error, isNull);
      expect(kit.system.activeActorCount, 1);
    });

    test('2. system.ask: fails with TimeoutException when target hangs', () {
      final silent = kit.system.spawn<_TestReq>(
        'Silent',
        (ctx) => Behavior((msg) => Behavior.same()),
      );

      String? result;
      Object? error;

      kit.system.ask<_TestReq, String>(
        silent,
        _TestReq('hang'),
        timeout: const Duration(milliseconds: 200),
        onDone: (res) => result = res,
        onError: (err, _) => error = err,
      );

      kit.advanceTime(const Duration(milliseconds: 200));

      expect(result, isNull);
      expect(error, isA<TimeoutException>());
      expect(kit.system.activeActorCount, 1);
    });

    test('3. system.ask: fails fast with StateError if target dies or crashes',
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
      kit.system.ask<_TestReq, String>(
        fragile,
        _TestReq('boom'),
        timeout: const Duration(seconds: 10),
        onDone: (_) {},
        onError: (err, _) => error = err,
      );
      kit.flush();

      expect(error, isA<StateError>());
      expect(kit.system.activeActorCount, 0);
    });

    test('4. system.ask: rejects reusing an already bound MessageEnvelope', () {
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          msg.reply(ctx, 'ok');
          return Behavior.same();
        }),
      );

      final reusedReq = _TestReq('once');
      kit.system.ask<_TestReq, String>(
        worker,
        reusedReq,
        onDone: (_) {},
        onError: (_, __) {},
      );
      kit.flush();

      expect(
        () => kit.system.ask<_TestReq, String>(
          worker,
          reusedReq,
          onDone: (_) {},
          onError: (_, __) {},
        ),
        throwsStateError,
      );
      kit.flush();

      expect(kit.system.activeActorCount, 1);
    });

    test('5. system.ask: fails with StateError on unexpected reply type', () {
      final rogue = kit.system.spawn<_TestReq>(
        'Rogue',
        (ctx) => Behavior((msg) {
          final replyTo = MessageEnvelopeUtils.getReplyTo(msg);
          ctx.system.send(replyTo, 42);
          return Behavior.same();
        }),
      );

      Object? error;
      kit.system.ask<_TestReq, String>(
        rogue,
        _TestReq('wrong_type'),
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
            msg.reply(ctx, 'future_ok');
          }
          return Behavior.same();
        }),
      );

      final okFuture = kit.system.askAsync<_TestReq, String>(
        worker,
        _TestReq('ok'),
      );
      kit.flush();
      expect(await okFuture, 'future_ok');

      final failFuture = kit.system.askAsync<_TestReq, String>(
        worker,
        _TestReq('hang'),
        timeout: const Duration(milliseconds: 50),
      );
      kit.advanceTime(const Duration(milliseconds: 50));
      await expectLater(failFuture, throwsA(isA<TimeoutException>()));
    });

    test('7. ActorContext.ask: delivers reply and aborts if parent stops', () {
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          if (msg.cmd == 'fast') {
            msg.reply(ctx, 'child_ok');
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
              worker,
              _TestReq('fast'),
              onDone: (res) => receivedByParent.add('got:$res'),
              onError: (err, _) => receivedByParent.add('err:$err'),
            );
          } else if (msg == 'start_hang_and_die') {
            ctx.ask<_TestReq, String>(
              worker,
              _TestReq('hang'),
              timeout: const Duration(seconds: 10),
              onDone: (res) => receivedByParent.add('got:$res'),
              onError: (err, _) => receivedByParent.add('err:$err'),
            );
            return Behavior.stopped();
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
          msg.reply(ctx, 'reply:${msg.cmd}');
          return Behavior.same();
        }),
      );

      final f1 = kit.system.askAsync<_TestReq, String>(
        worker,
        _TestReq('first'),
      );
      final f2 = kit.system.askAsync<_TestReq, String>(
        worker,
        _TestReq('second'),
      );
      final f3 = kit.system.askAsync<_TestReq, String>(
        worker,
        _TestReq('third'),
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

final class _TestReq with MessageEnvelope<_TestReq, String> {
  final String cmd;

  _TestReq(this.cmd);
}
