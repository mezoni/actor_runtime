import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/extensions/invoke.dart';

// 1. Sealed message protocol.
sealed class ProfileMsg {}

final class LoadProfile extends ProfileMsg {
  final String userId;
  final Duration latency;
  final Duration? timeout;
  final bool throwError;

  LoadProfile(
    this.userId, {
    required this.latency,
    this.timeout,
    this.throwError = false,
  });
}

final class _ProfileLoaded extends ProfileMsg {
  final String data;
  _ProfileLoaded(this.data);
}

final class _ProfileTimedOut extends ProfileMsg {
  final String userId;
  _ProfileTimedOut(this.userId);
}

final class _ProfileFailed extends ProfileMsg {
  final Object error;
  _ProfileFailed(this.error);
}

// 2. Simulated async network call supporting AbortSignal and simulated errors.
Future<String> _fetch(
  String url,
  AbortSignal signal,
  String userId, {
  required Duration latency,
  bool throwError = false,
}) {
  final completer = Completer<String>();
  final timer = Timer(latency, () {
    if (completer.isCompleted) {
      return;
    }
    if (throwError) {
      completer.completeError(
        StateError('HTTP 500 while fetching "$userId" from $url'),
        StackTrace.current,
      );
    } else {
      completer.complete('Profile($userId) from $url');
    }
  });

  signal.listen((reason) {
    timer.cancel();
    print('[_fetch] Aborted request for "$userId" -> $reason');
    if (!completer.isCompleted) {
      completer.completeError(reason, StackTrace.current);
    }
  });

  return completer.future;
}

// 3. Actor behavior using Invoke + AbortController + ctx.onStop.
Behavior<ProfileMsg> profileLoaderBehavior(ActorContext<ProfileMsg> ctx) {
  final actorAbort = AbortController();
  ctx.onStop(actorAbort.abort);
  final logger = ctx.logger;
  return Behavior((msg) {
    switch (msg) {
      case LoadProfile(
          :final userId,
          :final latency,
          :final timeout,
          :final throwError,
        ):
        logger.logInfo(
          'Loader',
          'Starting fetch for "$userId"...',
        );

        Invoke<String, String>(
          name: 'fetch:$userId',
          arg: userId,
          signal: actorAbort.signal,
          timeout: timeout,
          schedule: ctx.scheduler.schedule,
          fn: (signal, id) => _fetch(
            'https://example.com',
            signal,
            id,
            latency: latency,
            throwError: throwError,
          ),
          onDone: (data) => ctx.send(ctx.self, _ProfileLoaded(data)),
          onTimeout: () => ctx.send(ctx.self, _ProfileTimedOut(userId)),
          onError: (err, _) => ctx.send(ctx.self, _ProfileFailed(err)),
        );
        return Behavior.same();

      case _ProfileLoaded(:final data):
        logger.logInfo('Loader', 'Success -> $data');
        return Behavior.same();

      case _ProfileTimedOut(:final userId):
        logger.logInfo('Loader', 'Timeout for "$userId"');
        return Behavior.same();

      case _ProfileFailed(:final error):
        logger.logInfo('Loader', 'Failed -> $error');
        return Behavior.same();
    }
  });
}

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);
  final loader = system.spawn<ProfileMsg>('loader', profileLoaderBehavior);

  // 1. Fast request -> completes normally via onDone.
  system.send(
    loader,
    LoadProfile(
      'user_1',
      latency: const Duration(milliseconds: 30),
      timeout: const Duration(milliseconds: 150),
    ),
  );
  await Future<void>.delayed(const Duration(milliseconds: 60));

  // 2. Simulated failure -> triggers onError.
  system.send(
    loader,
    LoadProfile(
      'user_2',
      latency: const Duration(milliseconds: 30),
      throwError: true,
    ),
  );
  await Future<void>.delayed(const Duration(milliseconds: 60));

  // 3. Slow request -> aborts on 50ms timeout and triggers onTimeout.
  system.send(
    loader,
    LoadProfile(
      'user_3',
      latency: const Duration(milliseconds: 200),
      timeout: const Duration(milliseconds: 50),
    ),
  );
  await Future<void>.delayed(const Duration(milliseconds: 80));

  // 4. In-flight request aborted when actor stops (via ctx.onStop).
  system.send(
    loader,
    LoadProfile(
      'user_4',
      latency: const Duration(milliseconds: 300),
    ),
  );
  await Future<void>.delayed(const Duration(milliseconds: 30));
  system.stop(loader);

  await Future<void>.delayed(const Duration(milliseconds: 100));
  system.terminateAll();
}
