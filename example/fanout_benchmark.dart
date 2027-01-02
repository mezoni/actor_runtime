import 'dart:async';
import 'dart:io';

import 'package:actor_runtime/actors.dart';

final List<int> _actorCounts = List<int>.of([1000, 10000, 50000]);
const int _cycles = 3;

Future<void> main() async {
  print('=== Benchmark: Fan-Out / Fan-In (Scale & Memory) ===');
  print('Mode: ${Platform.executable.contains('dart') ? 'JIT' : 'AOT'}');
  print('Cycles per scale: $_cycles\n');

  final system = ActorSystem(enableCausalTracing: false);

  // Warmup
  await _runScaleBenchmark(system, 1000, isWarmup: true);

  for (final count in _actorCounts) {
    print('================================================================');
    print('Scale: $count concurrent actors');
    print('================================================================');
    await _runScaleBenchmark(system, count, isWarmup: false);
    print('');
  }

  await Future<void>.delayed(const Duration(milliseconds: 200));
  system.terminateAll();
}

// ============================================================================
// Messages
// ============================================================================

sealed class _WorkerMsg {
  const _WorkerMsg();
}

final class _WorkSend extends _WorkerMsg {
  final int value;
  final ActorRef<_CoordinatorMsg> replyTo;

  const _WorkSend(this.value, this.replyTo);
}

final class _WorkAsk extends _WorkerMsg implements Ask<_WorkerMsg, int> {
  final int value;

  const _WorkAsk(this.value);
}

sealed class _CoordinatorMsg {
  const _CoordinatorMsg();
}

final class _StartSendFanOut extends _CoordinatorMsg {
  final List<ActorRef<_WorkerMsg>> workers;
  final Completer<int> done;

  const _StartSendFanOut(this.workers, this.done);
}

final class _WorkerSendReply extends _CoordinatorMsg {
  final int result;

  const _WorkerSendReply(this.result);
}

final class _StartAskFanOut extends _CoordinatorMsg {
  final List<ActorRef<_WorkerMsg>> workers;
  final Completer<int> done;

  const _StartAskFanOut(this.workers, this.done);
}

// ============================================================================
// Benchmark runner for a specific actor count
// ============================================================================

Future<void> _runScaleBenchmark(
  ActorSystem system,
  int actorCount, {
  required bool isWarmup,
}) async {
  final rssBefore = ProcessInfo.currentRss;

  // 1. Measure Spawn
  final spawnSw = Stopwatch()..start();
  final workers = List<ActorRef<_WorkerMsg>>.generate(
    actorCount,
    (index) => system.spawn<_WorkerMsg>(
      'Worker_$index',
      (ctx) => Behavior((msg) {
        switch (msg) {
          case _WorkSend(:final value, :final replyTo):
            ctx.send(replyTo, _WorkerSendReply(value + 1));
          case _WorkAsk(:final value):
            ctx.envelope.reply(msg, value + 1);
        }
        return Behavior.same();
      }),
    ),
    growable: false,
  );
  spawnSw.stop();

  final rssAfterSpawn = ProcessInfo.currentRss;
  final rssDeltaBytes = rssAfterSpawn - rssBefore;
  final bytesPerActor = rssDeltaBytes > 0
      ? (rssDeltaBytes / actorCount).toStringAsFixed(0)
      : 'N/A';

  var pendingReplies = 0;
  var accumulatedSum = 0;
  Completer<int>? activeDone;

  final coordinator = system.spawn<_CoordinatorMsg>(
    'Coordinator_$actorCount',
    (ctx) => Behavior((msg) {
      switch (msg) {
        case _StartSendFanOut(:final workers, :final done):
          pendingReplies = workers.length;
          accumulatedSum = 0;
          activeDone = done;
          for (var i = 0; i < workers.length; i++) {
            ctx.send(workers[i], _WorkSend(i, ctx.self));
          }

        case _WorkerSendReply(:final result):
          accumulatedSum += result;
          pendingReplies--;
          if (pendingReplies == 0) {
            final done = activeDone;
            activeDone = null;
            if (done != null && !done.isCompleted) {
              done.complete(accumulatedSum);
            }
          }

        case _StartAskFanOut(:final workers, :final done):
          var remaining = workers.length;
          var sum = 0;
          for (var i = 0; i < workers.length; i++) {
            ctx.ask<_WorkerMsg, int>(
              workers[i],
              _WorkAsk(i),
              timeout: const Duration(seconds: 10),
              onDone: (res) {
                sum += res;
                remaining--;
                if (remaining == 0 && !done.isCompleted) {
                  done.complete(sum);
                }
              },
              onError: (err, st) {
                if (!done.isCompleted) {
                  done.completeError(err, st);
                }
              },
            );
          }
      }
      return Behavior.same();
    }),
  );

  // 2. Measure Concurrent Fan-Out / Fan-In (send)
  final sendTimes = List<int>.empty(growable: true);
  final cyclesToRun = isWarmup ? 1 : _cycles;

  for (var c = 0; c < cyclesToRun; c++) {
    final done = Completer<int>();
    final sw = Stopwatch()..start();
    system.send(coordinator, _StartSendFanOut(workers, done));
    final sum = await done.future;
    sw.stop();

    _verifyChecksum(sum, actorCount);
    sendTimes.add(sw.elapsedMicroseconds);
  }

  // 3. Measure Concurrent Fan-Out / Fan-In (ActorContext.ask)
  final askTimes = List<int>.empty(growable: true);
  for (var c = 0; c < cyclesToRun; c++) {
    final done = Completer<int>();
    final sw = Stopwatch()..start();
    system.send(coordinator, _StartAskFanOut(workers, done));
    final sum = await done.future;
    sw.stop();

    _verifyChecksum(sum, actorCount);
    askTimes.add(sw.elapsedMicroseconds);
  }

  // 4. Measure Stop
  final stopSw = Stopwatch()..start();
  system.stop(coordinator);
  for (var i = 0; i < workers.length; i++) {
    system.stop(workers[i]);
  }
  stopSw.stop();

  if (isWarmup) {
    return;
  }

  final avgSendUs = _avg(sendTimes);
  final avgAskUs = _avg(askTimes);

  print(
    'Spawn $actorCount actors:     ${_fmtDuration(spawnSw.elapsedMicroseconds, actorCount)}',
  );
  print(
    'Stop  $actorCount actors:     ${_fmtDuration(stopSw.elapsedMicroseconds, actorCount)}',
  );
  print(
    'RSS memory delta:        ${_fmtBytes(rssDeltaBytes)} (~$bytesPerActor B / actor)',
  );
  print(
    'Fan-Out/In (send):       ${_fmtDuration(avgSendUs, actorCount)}',
  );
  print(
    'Fan-Out/In (ctx.ask):    ${_fmtDuration(avgAskUs, actorCount)} '
    '(${(avgAskUs / avgSendUs).toStringAsFixed(2)}x vs send)',
  );
}

// ============================================================================
// Helpers
// ============================================================================

void _verifyChecksum(int actualSum, int n) {
  final expected = (n * (n + 1)) ~/ 2;
  if (actualSum != expected) {
    throw StateError('Checksum mismatch: expected $expected, got $actualSum');
  }
}

int _avg(List<int> values) => values.reduce((a, b) => a + b) ~/ values.length;

String _fmtDuration(int microseconds, int operations) {
  final ms = (microseconds / 1000).toStringAsFixed(2);
  final perOpNs = ((microseconds * 1000) / operations).toStringAsFixed(0);
  final kOpsPerSec = ((operations * 1000.0) / microseconds).toStringAsFixed(2);
  return '${ms.padLeft(7)} ms (${perOpNs.padLeft(5)} ns/op, ${kOpsPerSec.padLeft(7)} K op/sec)';
}

String _fmtBytes(int bytes) {
  if (bytes <= 0) return '0.00 MB';
  final mb = bytes / (1024 * 1024);
  return '${mb.toStringAsFixed(2)} MB';
}
