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
        timeout: const Duration(seconds: 5),
        onDone: (_) {},
        onError: (_, __) {},
      );
      kit.flush();

      expect(
        () => kit.system.ask<_TestReq, String>(
          worker,
          reusedReq,
          timeout: const Duration(seconds: 5),
          onDone: (_) {},
          onError: (_, __) {},
        ),
        throwsStateError,
      );
      kit.flush();

      expect(kit.system.activeActorCount, 1);
    });

    test('5. system.ask: fails with StateError on unexpected reply type', () {
      final rogue = kit.system.spawn<AnyMessageEnvelope>(
        'Rogue',
        (ctx) => Behavior((msg) {
          msg.reply(ctx, 42);
          return Behavior.same();
        }),
      );

      Object? capturedError;
      var doneCount = 0;

      kit.system.ask<AnyMessageEnvelope, String>(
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
          if (msg.cmd == 'ok') {
            msg.reply(ctx, 'future_ok');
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
          msg.reply(ctx, 'reply:${msg.cmd}');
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
      final worker = kit.system.spawn<_TestReq>(
        'StoppedWorker',
        (ctx) => Behavior((_) => Behavior.stopped()),
      );
      kit.system.send(worker, _TestReq('die'));
      kit.flush();
      expect(kit.system.activeActorCount, 0);

      Object? error;
      var doneCount = 0;

      final parent = kit.system.spawn<String>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'ask') {
            ctx.ask<_TestReq, String>(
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
        '10. ActorContext.ask: rejects reusing an already bound MessageEnvelope',
        () {
      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          msg.reply(ctx, 'ok');
          return Behavior.same();
        }),
      );

      final reused = _TestReq('once');
      Object? caught;

      final parent = kit.system.spawn<String>(
        'Parent',
        (ctx) => Behavior((msg) {
          if (msg == 'run') {
            ctx.ask<_TestReq, String>(
              worker,
              reused,
              timeout: const Duration(seconds: 5),
              onDone: (_) {},
              onError: (_, __) {},
            );
            try {
              ctx.ask<_TestReq, String>(
                worker,
                reused,
                timeout: const Duration(seconds: 5),
                onDone: (_) {},
                onError: (_, __) {},
              );
            } catch (e) {
              caught = e;
            }
          }
          return Behavior.same();
        }),
      );

      kit.system.send(parent, 'run');
      kit.flush();

      expect(caught, isA<StateError>());
      expect(kit.system.activeActorCount, 2);
    });

    test(
        '11. ActorContext.ask: correlates out-of-order concurrent replies without temp actors',
        () {
      final saved = <_TestReq>[];
      final worker = kit.system.spawn<_TestReq>(
        'DelayedWorker',
        (ctx) => Behavior((msg) {
          if (msg.cmd == 'flush_reverse') {
            for (final req in saved.reversed) {
              req.reply(ctx, 'reply:${req.cmd}');
            }
            saved.clear();
          } else {
            saved.add(msg);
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
              ctx.ask<_TestReq, String>(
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
            ctx.send(worker, _TestReq('flush_reverse'));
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
          msg.reply(ctx, '${msg.cmd}_done');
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
      final worker = kit.system.spawn<_TestReq>(
        'SlowWorker',
        (ctx) => Behavior((msg) {
          capturedReq = msg;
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

      // Timeout fires
      kit.advanceTime(const Duration(milliseconds: 200));
      expect(capturedError, isA<TimeoutException>());
      expect(doneCount, 0);

      // Late reply arrives in the mailbox after timeout:
      // tryHandleResponse must swallow it without leaking into Behavior
      MessageEnvelopeUtils.setResponse(
        capturedReq!,
        const AskSuccess('too_late'),
      );
      kit.system.send(parent, capturedReq);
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
          final replyTo = MessageEnvelopeUtils.getReplyTo(msg);
          MessageEnvelopeUtils.setResponse(msg, const AskSuccess(42));
          ctx.system.send(replyTo, msg);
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
        '16. BEFORE: replyError throws StateError when envelope is unbound or sent without reply',
        () {
      final unbound = _TestReq('unbound');
      final noReply = _TestReq('no_reply');
      Object? unboundError;
      Object? noReplyError;

      final worker = kit.system.spawn<_TestReq>(
        'Worker',
        (ctx) => Behavior((msg) {
          try {
            msg.replyError(ctx, StateError('boom'));
          } catch (e) {
            noReplyError = e;
          }

          try {
            unbound.replyError(ctx, StateError('boom'));
          } catch (e) {
            unboundError = e;
          }

          return Behavior.same();
        }),
      );

      kit.system.send(worker, noReply);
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
          if (msg.cmd == 'explicit_trace') {
            msg.replyError(ctx, domainError, explicitTrace);
          } else {
            msg.replyError(ctx, domainError);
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
          msg.replyError(ctx, domainError);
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
          msg.replyError(ctx, StateError('first failure'));
          try {
            msg.reply(ctx, 'second response');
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
      ActorContext<_TestReq>? workerCtx;

      final worker = kit.system.spawn<_TestReq>(
        'SlowErrorWorker',
        (ctx) => Behavior((msg) {
          workerCtx = ctx;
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

      // Timeout fires first
      kit.advanceTime(const Duration(milliseconds: 200));
      expect(errors, hasLength(1));
      expect(errors.single, isA<TimeoutException>());

      // Worker sends replyError after timeout has already expired
      capturedReq!.replyError(workerCtx!, StateError('late failure'));
      kit.flush();

      expect(doneCount, 0);
      expect(errors, hasLength(1));
      expect(unexpectedMessages, isEmpty);
      expect(kit.system.activeActorCount, 2);
    });
  });
}

final class _TestReq with MessageEnvelope<_TestReq, String> {
  final String cmd;

  _TestReq(this.cmd);
}
