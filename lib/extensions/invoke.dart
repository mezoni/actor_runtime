import 'dart:async';

import 'abort_controller.dart';

/// Invokes an asynchronous function [fn] with an [Arg], cooperative
/// cancellation via [AbortSignal], and an optional [timeout].
final class Invoke<Arg, Res> {
  /// Starts a cancellable invocation of [fn] with [arg].
  ///
  /// Aborts the inner signal passed to [fn] either when the parent [signal]
  /// aborts or when [timeout] expires.
  ///
  /// Throws an [ArgumentError] if [timeout] is specified without [onTimeout].
  Invoke({
    String? name,
    required Arg arg,
    required Future<Res> Function(AbortSignal signal, Arg arg) fn,
    required AbortSignal signal,
    Duration? timeout,
    required Timer Function(Duration duration, void Function() callback)
        schedule,
    void Function(Res result)? onDone,
    void Function(Object error, StackTrace stackTrace)? onError,
    void Function()? onTimeout,
  }) {
    if (timeout != null && onTimeout == null) {
      throw ArgumentError.value(
        onTimeout,
        'onTimeout',
        'onTimeout must be provided when timeout is specified.',
      );
    }

    if (signal.isAborted) {
      return;
    }

    final controller = AbortController();
    final innerSignal = controller.signal;
    final unlisten = signal.listen(controller.abort);

    Timer? timer;
    var timedOut = false;

    if (timeout != null) {
      timer = schedule(timeout, () {
        if (innerSignal.isAborted) {
          return;
        }

        timedOut = true;
        unlisten();
        final message = name == null
            ? 'Invocation timed out'
            : 'Invocation "$name" timed out';
        controller.abort(TimeoutException(message, timeout));
        onTimeout?.call();
      });
    }

    unawaited(() async {
      try {
        final result = await fn(innerSignal, arg);
        if (!innerSignal.isAborted && !timedOut) {
          onDone?.call(result);
        }
      } on Object catch (error, stackTrace) {
        if (!innerSignal.isAborted && !timedOut) {
          onError?.call(error, stackTrace);
        }
      } finally {
        timer?.cancel();
        unlisten();
      }
    }());
  }
}
