import 'dart:async';

import 'package:actor_runtime/actors.dart';

const int _warmupIterations = 2000;
const int _cycles = 5;
const int _requestsPerCycle = 10000;

Future<void> main() async {
  print('=== Benchmark: Ping-Pong vs ActorContext.ask vs system.ask ===');
  print('Cycles: $_cycles x $_requestsPerCycle requests\n');

  final system = ActorSystem();

  // 1. Warmup JIT
  await _runPingPong(system, _warmupIterations);
  await _runActorAsk(system, _warmupIterations);
  await _runExternalAsk(system, _warmupIterations);

  // 2. Measure 5 cycles x 1000 requests
  final pingPongTimes = <int>[];
  final actorAskTimes = <int>[];
  final externalAskTimes = <int>[];

  for (var cycle = 1; cycle <= _cycles; cycle++) {
    final ppUs = await _runPingPong(system, _requestsPerCycle);
    final aaUs = await _runActorAsk(system, _requestsPerCycle);
    final eaUs = await _runExternalAsk(system, _requestsPerCycle);

    pingPongTimes.add(ppUs);
    actorAskTimes.add(aaUs);
    externalAskTimes.add(eaUs);

    print(
      'Cycle $cycle:\n'
      '  Ping-Pong:              ${_fmt(ppUs)}\n'
      '  ActorContext.ask:       ${_fmt(aaUs)}\n'
      '  system.ask (tempActor): ${_fmt(eaUs)}',
    );
  }

  print('\n--- Summary (Average over $_cycles cycles) ---');
  final avgPp = _avg(pingPongTimes);
  final avgAa = _avg(actorAskTimes);
  final avgEa = _avg(externalAskTimes);

  print('Ping-Pong (send):            ${_fmt(avgPp)} (1.00x baseline)');
  print(
    'ActorContext.ask (in-cell):  ${_fmt(avgAa)} '
    '(${(avgAa / avgPp).toStringAsFixed(2)}x vs ping-pong)',
  );
  print(
    'system.ask (tempActor):      ${_fmt(avgEa)} '
    '(${(avgEa / avgAa).toStringAsFixed(2)}x slower than ActorContext.ask)',
  );

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}

// ============================================================================
// 1. Two actors with pure Ping-Pong (send / send)
// ============================================================================

sealed class _PingPongMsg {
  const _PingPongMsg();
}

final class _PingTime extends _PingPongMsg {
  final ActorRef<_PingPongMsg> replyTo;

  _PingTime(this.replyTo);
}

final class _PongTime extends _PingPongMsg {
  final Duration now;

  _PongTime(this.now);
}

final class _StartPingPong extends _PingPongMsg {}

Future<int> _runPingPong(ActorSystem system, int count) async {
  final done = Completer<void>();

  final responder = system.spawn<_PingPongMsg>(
    'PpResponder',
    (ctx) => Behavior((msg) {
      if (msg is _PingTime) {
        ctx.send(msg.replyTo, _PongTime(ctx.system.scheduler.now));
      }
      return Behavior.same();
    }),
  );

  var remaining = count;
  late final ActorRef<_PingPongMsg> initiator;
  initiator = system.spawn<_PingPongMsg>(
    'PpInitiator',
    (ctx) => Behavior((msg) {
      switch (msg) {
        case _StartPingPong():
          ctx.send(responder, _PingTime(initiator));
        case _PongTime():
          remaining--;
          if (remaining > 0) {
            ctx.send(responder, _PingTime(initiator));
          } else if (!done.isCompleted) {
            done.complete();
          }
        case _PingTime():
          break;
      }
      return Behavior.same();
    }),
  );

  final sw = Stopwatch()..start();
  system.send(initiator, _StartPingPong());
  await done.future;
  sw.stop();

  system.stop(initiator);
  system.stop(responder);
  return sw.elapsedMicroseconds;
}

// ============================================================================
// 2. Two actors with ActorContext.ask (in-mailbox correlation, no tempActor)
// ============================================================================

sealed class _TimeAskMsg {}

final class _AskTimeReq extends _TimeAskMsg
    implements Ask<_TimeAskMsg, Duration> {}

sealed class _CallerMsg {}

final class _StartActorAsk extends _CallerMsg {}

Future<int> _runActorAsk(ActorSystem system, int count) async {
  final done = Completer<void>();

  final responder = system.spawn<_TimeAskMsg>(
    'AskResponder',
    (ctx) => Behavior((msg) {
      if (msg is _AskTimeReq) {
        final env = ctx.envelope;
        env.reply(msg, ctx.scheduler.now);
      }

      return Behavior.same();
    }),
  );

  var remaining = count;
  final initiator = system.spawn<_CallerMsg>(
    'AskInitiator',
    (ctx) => Behavior((msg) {
      if (msg is _StartActorAsk) {
        void sendNext() {
          ctx.ask<_TimeAskMsg, Duration>(
            responder,
            _AskTimeReq(),
            timeout: const Duration(seconds: 500000000000),
            onDone: (_) {
              remaining--;
              if (remaining > 0) {
                sendNext();
              } else if (!done.isCompleted) {
                done.complete();
              }
            },
            onError: (err, st) {
              if (!done.isCompleted) done.completeError(err, st);
            },
          );
        }

        sendNext();
      }
      return Behavior.same();
    }),
  );

  final sw = Stopwatch()..start();
  system.send(initiator, _StartActorAsk());
  await done.future;
  sw.stop();

  system.stop(initiator);
  system.stop(responder);
  return sw.elapsedMicroseconds;
}

// ============================================================================
// 3. External system.ask (spawns tempActor per request)
// ============================================================================

Future<int> _runExternalAsk(ActorSystem system, int count) async {
  final done = Completer<void>();

  final responder = system.spawn<_TimeAskMsg>(
    'ExtAskResponder',
    (ctx) => Behavior((msg) {
      if (msg is _AskTimeReq) {
        final env = ctx.envelope;
        env.reply(msg, ctx.scheduler.now);
      }
      return Behavior.same();
    }),
  );

  var remaining = count;
  void sendNext() {
    system.ask<_TimeAskMsg, Duration>(
      responder,
      _AskTimeReq(),
      timeout: const Duration(seconds: 5),
      onDone: (_) {
        remaining--;
        if (remaining > 0) {
          sendNext();
        } else if (!done.isCompleted) {
          done.complete();
        }
      },
      onError: (err, st) {
        if (!done.isCompleted) done.completeError(err, st);
      },
    );
  }

  final sw = Stopwatch()..start();
  sendNext();
  await done.future;
  sw.stop();

  system.stop(responder);
  return sw.elapsedMicroseconds;
}

// ============================================================================
// Formatting helpers
// ============================================================================

int _avg(List<int> values) => values.reduce((a, b) => a + b) ~/ values.length;

String _fmt(int microseconds) {
  final ms = (microseconds / 1000).toStringAsFixed(2);
  final perOpNs =
      ((microseconds * 1000) / _requestsPerCycle).toStringAsFixed(0);
  final kOpsPerSec =
      ((_requestsPerCycle * 1000.0) / microseconds).toStringAsFixed(2);
  return '${ms.padLeft(6)} ms (${perOpNs.padLeft(5)} ns/op, ${kOpsPerSec.padLeft(6)} K op/sec)';
}
