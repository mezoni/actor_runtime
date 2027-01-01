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
          final env = ctx.envelope;
          env.reply(msg, 'ok:${msg.cmd}');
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
        timeout: const Duration(seconds: 5),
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

    test('4. system.ask: rejects replying twice on the same Envelope', () {
      Object? secondReplyError;
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          final env = ctx.envelope;
          env.reply(msg, 'ok');
          try {
            env.reply(msg, 'duplicate');
          } catch (e) {
            secondReplyError = e;
          }
          return Behavior.same();
        }),
      );

      final replies = <String>[];
      kit.system.ask<_TestReq, String>(
        worker,
        _TestReq('once'),
        timeout: const Duration(seconds: 5),
        onDone: replies.add,
        onError: (_, __) {},
      );
      kit.flush();

      expect(replies, ['ok']);
      expect(secondReplyError, isA<StateError>());
      expect(kit.system.activeActorCount, 1);
    });

    test('5. system.ask: fails with StateError on unexpected reply type', () {
      final rogue = kit.system.spawn<Ask<Object, Object?>>(
        'Rogue',
        (ctx) => Behavior((msg) {
          final env = ctx.envelope;
          env.reply(msg, 42);
          return Behavior.same();
        }),
      );

      Object? capturedError;
      var doneCount = 0;

      kit.system.ask<Ask<Object, Object?>, String>(
        rogue,
        _TestReq('wrong_type'),
        timeout: const Duration(seconds: 5),
        onDone: (_) => doneCount++,
        onError: (err, _) => capturedError = err,
      );
      kit.flush();

      expect(doneCount, 0);
      expect(
        capturedError,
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
          final env = ctx.envelope;
          if (msg.cmd == 'ok') {
            env.reply(msg, 'future_ok');
          }
          return Behavior.same();
        }),
      );

      final okFuture = kit.system.askAsync<_TestReq, String>(
        worker,
        _TestReq('ok'),
        timeout: const Duration(seconds: 5),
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
            final env = ctx.envelope;
            env.reply(msg, 'child_ok');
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
              timeout: const Duration(seconds: 5),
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
          final env = ctx.envelope;
          env.reply(msg, 'reply:${msg.cmd}');
          return Behavior.same();
        }),
      );

      final f1 = kit.system.askAsync<_TestReq, String>(
        worker,
        _TestReq('first'),
        timeout: const Duration(seconds: 5),
      );
      final f2 = kit.system.askAsync<_TestReq, String>(
        worker,
        _TestReq('second'),
        timeout: const Duration(seconds: 5),
      );
      final f3 = kit.system.askAsync<_TestReq, String>(
        worker,
        _TestReq('third'),
        timeout: const Duration(seconds: 5),
      );

      kit.flush();

      expect(await Future.wait([f1, f2, f3]), [
        'reply:first',
        'reply:second',
        'reply:third',
      ]);
      expect(kit.system.activeActorCount, 1);
    });

    test('9. ActorContext.ask: fails fast if target is already stopped', () {
      final worker = kit.system.spawn<Object?>(
        'StoppedWorker',
        (ctx) => Behavior((_) => Behavior.stopped()),
      );
      kit.system.send(worker, 'die');
      kit.flush();
      expect(kit.system.activeActorCount, 0);

      Object? error;
      var doneCount = 0;

      final parent = kit.system.spawn<String>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'ask') {
            ctx.ask<Object?, String>(
              worker,
              _TestReq('ping'),
              timeout: const Duration(seconds: 5),
              onDone: (_) => doneCount++,
              onError: (err, _) => error = err,
            );
          }
          return Behavior.same();
        }),
      );

      kit.system.send(parent, 'ask');
      kit.flush();

      expect(doneCount, 0);
      expect(error, isA<StateError>());
      expect(kit.system.activeActorCount, 1);
    });

    test(
        '10. ActorContext.ask: allows reusing the same immutable Ask message across multiple calls',
        () {
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          ctx.envelope.reply(msg, 'ok:${msg.cmd}');
          return Behavior.same();
        }),
      );

      final reused = _TestReq('shared');
      final replies = <String>[];

      final parent = kit.system.spawn<String>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'run') {
            ctx.ask<_TestReq, String>(
              worker,
              reused,
              timeout: const Duration(seconds: 5),
              onDone: replies.add,
              onError: (_, __) {},
            );
            ctx.ask<_TestReq, String>(
              worker,
              reused,
              timeout: const Duration(seconds: 5),
              onDone: replies.add,
              onError: (_, __) {},
            );
          }
          return Behavior.same();
        }),
      );

      kit.system.send(parent, 'run');
      kit.flush();

      expect(replies, ['ok:shared', 'ok:shared']);
      expect(kit.system.activeActorCount, 2);
    });

    test(
        '11. ActorContext.ask: correlates out-of-order concurrent replies without temp actors',
        () {
      final saved = <(Envelope, _TestReq)>[];
      final worker = kit.system.spawn<Object?>(
        'DelayedWorker',
        (ctx) => Behavior((msg) {
          if (msg == 'flush_reverse') {
            for (final (env, req) in saved.reversed) {
              env.reply(req, 'reply:${req.cmd}');
            }
            saved.clear();
          } else if (msg is _TestReq) {
            saved.add((ctx.envelope, msg));
          }
          return Behavior.same();
        }),
      );

      final log = <String>[];

      final parent = kit.system.spawn<String>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'start') {
            for (final name in ['a', 'b', 'c']) {
              ctx.ask<Object?, String>(
                worker,
                _TestReq(name),
                timeout: const Duration(seconds: 5),
                onDone: log.add,
                onError: (err, _) {
                  log.add('err:$err');
                },
              );
            }
            expect(kit.system.activeActorCount, 2);
            ctx.send(worker, 'flush_reverse');
          }
          return Behavior.same();
        }),
      );

      kit.system.send(parent, 'start');
      kit.flush();

      expect(log, ['reply:c', 'reply:b', 'reply:a']);
      expect(kit.system.activeActorCount, 2);
    });

    test('12. ActorContext.ask: supports reentrant ask inside onDone', () {
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          final env = ctx.envelope;
          env.reply(msg, '${msg.cmd}_done');
          return Behavior.same();
        }),
      );

      final log = <String>[];

      final parent = kit.system.spawn<String>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'start') {
            ctx.ask<_TestReq, String>(
              worker,
              _TestReq('step1'),
              timeout: const Duration(seconds: 5),
              onDone: (res1) {
                log.add(res1);
                ctx.ask<_TestReq, String>(
                  worker,
                  _TestReq('step2'),
                  timeout: const Duration(seconds: 5),
                  onDone: log.add,
                  onError: (err, _) {
                    log.add('err2:$err');
                  },
                );
              },
              onError: (err, _) {
                log.add('err1:$err');
              },
            );
          }
          return Behavior.same();
        }),
      );

      kit.system.send(parent, 'start');
      kit.flush();

      expect(log, ['step1_done', 'step2_done']);
      expect(kit.system.activeActorCount, 2);
    });

    test(
        '13. ActorContext.ask: fails with TimeoutException and swallows late reply without leaking into Behavior',
        () {
      _TestReq? capturedReq;
      Envelope? capturedEnvelope;
      final worker = kit.system.spawn<_TestReq>(
        'SlowWorker',
        (ctx) => Behavior((msg) {
          capturedReq = msg;
          capturedEnvelope = ctx.envelope;
          return Behavior.same();
        }),
      );

      final unexpectedMessages = <Object?>[];
      Object? capturedError;
      var doneCount = 0;

      final parent = kit.system.spawn<Object?>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'start') {
            ctx.ask<_TestReq, String>(
              worker,
              _TestReq('slow'),
              timeout: const Duration(milliseconds: 200),
              onDone: (_) => doneCount++,
              onError: (err, _) => capturedError = err,
            );
          } else {
            unexpectedMessages.add(msg);
          }
          return Behavior.same();
        }),
      );

      kit.system.send(parent, 'start');
      kit.flush();
      expect(capturedReq, isNotNull);
      expect(capturedEnvelope, isNotNull);

      // Timeout fires
      kit.advanceTime(const Duration(milliseconds: 200));
      expect(capturedError, isA<TimeoutException>());
      expect(doneCount, 0);

      // Late reply arrives in the mailbox after timeout:
      // tryHandleResponse must swallow it without leaking into Behavior
      capturedEnvelope!.reply(capturedReq!, 'too_late');
      kit.flush();

      expect(doneCount, 0);
      expect(unexpectedMessages, isEmpty);
      expect(kit.system.activeActorCount, 2);
    });

    test(
        '14. ActorContext.ask: fails with StateError if target crashes mid-flight',
        () {
      final fragile = kit.system.spawn<_TestReq>(
        'FragileWorker',
        (ctx) => Behavior((msg) {
          if (msg.cmd == 'boom') {
            throw StateError('Worker crashed');
          }
          return Behavior.same();
        }),
      );

      Object? capturedError;
      var doneCount = 0;

      final parent = kit.system.spawn<String>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'start') {
            ctx.ask<_TestReq, String>(
              fragile,
              _TestReq('boom'),
              timeout: const Duration(seconds: 10),
              onDone: (_) => doneCount++,
              onError: (err, _) => capturedError = err,
            );
          }
          return Behavior.same();
        }),
      );

      kit.system.send(parent, 'start');
      kit.flush();

      expect(doneCount, 0);
      expect(capturedError, isA<StateError>());
      expect(kit.system.activeActorCount, 1);
    });

    test(
        '15. ActorContext.ask: fails with StateError on unexpected reply payload type',
        () {
      final rogue = kit.system.spawn<_TestReq>(
        'RogueWorker',
        (ctx) => Behavior((msg) {
          final envelope = ctx.envelope;
          final replyTo = EnvelopeAccessor.getSender(envelope)!;
          EnvelopeAccessor.completeSuccess(envelope, 42);
          EnvelopeAccessor.setContext(envelope, null);
          ctx.system.sendEnvelope(replyTo, envelope);
          return Behavior.same();
        }),
      );

      Object? capturedError;
      var doneCount = 0;

      final parent = kit.system.spawn<String>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'start') {
            ctx.ask<_TestReq, String>(
              rogue,
              _TestReq('wrong_type'),
              timeout: const Duration(seconds: 5),
              onDone: (_) => doneCount++,
              onError: (err, _) => capturedError = err,
            );
          }
          return Behavior.same();
        }),
      );

      kit.system.send(parent, 'start');
      kit.flush();

      expect(doneCount, 0);
      expect(
        capturedError,
        isA<StateError>().having(
          (e) => e.message,
          'message',
          contains('Expected reply of type String'),
        ),
      );
      expect(kit.system.activeActorCount, 2);
    });

    // =========================================================================
    // replyError: Before / During / After lifecycle coverage
    // =========================================================================

    test(
        '16. BEFORE: replyError throws StateError when envelope is unbound or has no sender',
        () {
      final unboundReq = _TestReq('unbound');
      final unboundEnv = Envelope(payload: unboundReq);
      final noReplyReq = _TestReq('no_reply');
      Object? unboundError;
      Object? noReplyError;

      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          final env = ctx.envelope;
          try {
            env.replyError(msg, StateError('boom'));
          } catch (e) {
            noReplyError = e;
          }

          try {
            unboundEnv.replyError(unboundReq, StateError('boom'));
          } catch (e) {
            unboundError = e;
          }

          return Behavior.same();
        }),
      );

      // Sending an Ask message via send() is rejected immediately
      expect(
        () => kit.system.send(worker, _TestReq('forbidden')),
        throwsArgumentError,
      );

      // Deliver an envelope without a sender directly to verify replyError guard
      kit.system.sendEnvelope(worker, Envelope(payload: noReplyReq));
      kit.flush();

      expect(noReplyError, isA<StateError>());
      expect(unboundError, isA<StateError>());
    });

    test(
        '17. DURING: system.ask and askAsync deliver exact error and stackTrace from replyError',
        () async {
      final domainError = FormatException('Invalid order payload');
      final explicitTrace = StackTrace.fromString('custom_trace_line');

      final worker = kit.system.spawn<_TestReq>(
        'FailingWorker',
        (ctx) => Behavior((msg) {
          final env = ctx.envelope;
          if (msg.cmd == 'explicit_trace') {
            env.replyError(msg, domainError, explicitTrace);
          } else {
            env.replyError(msg, domainError);
          }
          return Behavior.same();
        }),
      );

      // 1. Callback-based system.ask with explicit StackTrace
      Object? capturedError;
      StackTrace? capturedTrace;
      var doneCount = 0;

      kit.system.ask<_TestReq, String>(
        worker,
        _TestReq('explicit_trace'),
        timeout: const Duration(seconds: 5),
        onDone: (_) => doneCount++,
        onError: (err, st) {
          capturedError = err;
          capturedTrace = st;
        },
      );
      kit.flush();

      expect(doneCount, 0);
      expect(capturedError, same(domainError));
      expect(capturedTrace, same(explicitTrace));

      // 2. Future-based system.askAsync without explicit StackTrace
      final future = kit.system.askAsync<_TestReq, String>(
        worker,
        _TestReq('default_trace'),
        timeout: const Duration(seconds: 5),
      );
      kit.flush();

      await expectLater(future, throwsA(same(domainError)));
      expect(kit.system.activeActorCount, 1);
    });

    test(
        '18. DURING: ActorContext.ask delivers replyError in-cell without crashing target or leaking into Behavior',
        () {
      final domainError = ArgumentError('Insufficient balance');

      final worker = kit.system.spawn<_TestReq>(
        'AccountWorker',
        (ctx) => Behavior((msg) {
          final env = ctx.envelope;
          env.replyError(msg, domainError);
          return Behavior.same();
        }),
      );

      final unexpectedMessages = <Object?>[];
      Object? capturedError;
      var doneCount = 0;

      final parent = kit.system.spawn<Object?>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'start') {
            ctx.ask<_TestReq, String>(
              worker,
              _TestReq('withdraw'),
              timeout: const Duration(seconds: 5),
              onDone: (_) => doneCount++,
              onError: (err, _) => capturedError = err,
            );
          } else {
            unexpectedMessages.add(msg);
          }
          return Behavior.same();
        }),
      );

      kit.system.send(parent, 'start');
      kit.flush();

      expect(doneCount, 0);
      expect(capturedError, same(domainError));
      expect(unexpectedMessages, isEmpty);
      // Both actors remain alive because replyError is a business failure, not a crash
      expect(kit.system.activeActorCount, 2);
    });

    test(
        '19. DURING: calling reply after replyError (or replyError twice) throws StateError without duplicate delivery',
        () {
      Object? duplicateError;

      final worker = kit.system.spawn<_TestReq>(
        'DoubleReplyWorker',
        (ctx) => Behavior((msg) {
          final env = ctx.envelope;
          env.replyError(msg, StateError('first failure'));
          try {
            env.reply(msg, 'second response');
          } catch (e) {
            duplicateError = e;
          }
          return Behavior.same();
        }),
      );

      var errorCount = 0;
      var doneCount = 0;

      kit.system.ask<_TestReq, String>(
        worker,
        _TestReq('once'),
        timeout: const Duration(seconds: 5),
        onDone: (_) => doneCount++,
        onError: (_, __) => errorCount++,
      );
      kit.flush();

      expect(errorCount, 1);
      expect(doneCount, 0);
      expect(duplicateError, isA<StateError>());
    });

    test(
        '20. AFTER: late replyError after timeout is swallowed without overwriting TimeoutException or leaking into Behavior',
        () {
      _TestReq? capturedReq;
      Envelope? capturedEnvelope;

      final worker = kit.system.spawn<_TestReq>(
        'SlowErrorWorker',
        (ctx) => Behavior((msg) {
          capturedEnvelope = ctx.envelope;
          capturedReq = msg;
          return Behavior.same();
        }),
      );

      final unexpectedMessages = <Object?>[];
      final errors = <Object>[];
      var doneCount = 0;

      final parent = kit.system.spawn<Object?>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'start') {
            ctx.ask<_TestReq, String>(
              worker,
              _TestReq('slow_fail'),
              timeout: const Duration(milliseconds: 200),
              onDone: (_) => doneCount++,
              onError: (err, _) => errors.add(err),
            );
          } else {
            unexpectedMessages.add(msg);
          }
          return Behavior.same();
        }),
      );

      kit.system.send(parent, 'start');
      kit.flush();
      expect(capturedReq, isNotNull);
      expect(capturedEnvelope, isNotNull);

      // Timeout fires first
      kit.advanceTime(const Duration(milliseconds: 200));
      expect(errors, hasLength(1));
      expect(errors.single, isA<TimeoutException>());

      // Worker sends replyError after timeout has already expired
      capturedEnvelope!.replyError(capturedReq!, StateError('late failure'));
      kit.flush();

      expect(doneCount, 0);
      expect(errors, hasLength(1));
      expect(unexpectedMessages, isEmpty);
      expect(kit.system.activeActorCount, 2);
    });
  });
}

final class _TestReq implements Ask<_TestReq, String> {
  final String cmd;

  _TestReq(this.cmd);
}
