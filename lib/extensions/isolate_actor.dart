import 'dart:async';
import 'dart:collection';
import 'dart:isolate';

import '../actors.dart';

/// Error thrown when an isolate actor fails with an unsendable exception or
/// exits unexpectedly without completing normally.
final class RemoteError implements Exception {
  final String message;

  final StackTrace stackTrace;

  RemoteError(this.message, [String stackTraceString = ''])
      : stackTrace = stackTraceString.isEmpty
            ? StackTrace.empty
            : StackTrace.fromString(stackTraceString);

  @override
  String toString() => 'RemoteError: $message';
}

extension IsolateActorExtension on ActorSystem {
  /// Spawns an actor running inside a dedicated physical [Isolate].
  ///
  /// Messages are strictly queued in FIFO order and flushed to the worker
  /// isolate via a single scheduled drain loop once the isolate completes its
  /// startup handshake.
  ActorRef<Msg> spawnInIsolate<Msg extends RequestMessage<Msg>>(
    String name,
    BehaviorFactory<Msg> factory,
  ) {
    final mainReceivePort = ReceivePort();
    final pendingEnvelopes = ListQueue<_RemoteEnvelope<Msg>>();
    final activeReplyPorts = <ReceivePort>{};

    Isolate? isolate;
    SendPort? workerSendPort;
    var isStopping = false;
    var isPortClosed = false;
    var isFlushScheduled = false;
    var isFlushing = false;

    void closeMainPort() {
      if (isPortClosed) {
        return;
      }
      isPortClosed = true;
      mainReceivePort.close();
    }

    void requestStop() {
      if (isStopping) {
        return;
      }

      isStopping = true;
      pendingEnvelopes.clear();
      for (final port in activeReplyPorts) {
        port.close();
      }
      activeReplyPorts.clear();

      workerSendPort?.send(const _ShutdownIsolate());
      isolate?.kill(priority: Isolate.immediate);
      closeMainPort();
    }

    void flush() {
      isFlushScheduled = false;
      final port = workerSendPort;
      if (isStopping || port == null || isFlushing) {
        return;
      }

      isFlushing = true;
      try {
        while (!isStopping && pendingEnvelopes.isNotEmpty) {
          port.send(pendingEnvelopes.removeFirst());
        }
      } finally {
        isFlushing = false;
      }
    }

    void scheduleFlush() {
      if (isStopping ||
          workerSendPort == null ||
          isFlushScheduled ||
          isFlushing) {
        return;
      }

      isFlushScheduled = true;
      scheduler.schedule(Duration.zero, flush);
    }

    void enqueue(_RemoteEnvelope<Msg> envelope) {
      if (isStopping) {
        return;
      }

      pendingEnvelopes.addLast(envelope);
      scheduleFlush();
    }

    late final ActorRef<Object?> rawProxyRef;
    rawProxyRef = spawn<Object?>(
      name,
      (ctx) {
        return Behavior<Object?>(
          (rawMsg) {
            if (rawMsg is _ProxyCrashSignal) {
              Error.throwWithStackTrace(rawMsg.error, rawMsg.stackTrace);
            }

            final msg = rawMsg as Msg;
            final hostReplyRef = msg.replyTo;
            if (hostReplyRef != null) {
              final replyReceiver = ReceivePort();
              activeReplyPorts.add(replyReceiver);
              replyReceiver.listen((reply) {
                activeReplyPorts.remove(replyReceiver);
                replyReceiver.close();
                if (!isStopping) {
                  send(hostReplyRef, reply);
                }
              });

              enqueue(_RemoteEnvelope<Msg>(msg, replyReceiver.sendPort));
            } else {
              enqueue(_RemoteEnvelope<Msg>(msg));
            }

            return Behavior.same();
          },
          onStop: requestStop,
        );
      },
    );

    final proxyRef = ActorRef<Msg>.castFrom(rawProxyRef);

    void failProxy(Object error, StackTrace stackTrace) {
      requestStop();
      if (activeActors.contains(rawProxyRef)) {
        send(rawProxyRef, _ProxyCrashSignal(error, stackTrace));
      }
    }

    mainReceivePort.listen((message) {
      if (message == null) {
        isolate = null;
        closeMainPort();
        if (!isStopping) {
          final error = RemoteError(
            'Isolate "$name" exited unexpectedly without completing',
            '',
          );
          failProxy(error, StackTrace.empty);
        }
        return;
      }

      if (isStopping) {
        return;
      }

      switch (message) {
        case _IsolateReady(:final workerPort):
          workerSendPort = workerPort;
          scheduleFlush();
          break;

        case _IsolateCompleted():
          requestStop();
          stop(rawProxyRef);
          break;

        case _IsolateCrashed(:final error, :final stackTrace):
          failProxy(error, stackTrace);
          break;

        case [final errorText, final stackText]:
          final error = RemoteError(
            errorText?.toString() ?? 'Isolate "$name" crashed',
            stackText?.toString() ?? '',
          );

          failProxy(error, error.stackTrace);
          break;
      }
    });

    unawaited(
      Isolate.spawn<_WorkerInit<Msg>>(
        _isolateWorkerEntry<Msg>,
        _WorkerInit<Msg>(
          name: name,
          factory: factory,
          mainPort: mainReceivePort.sendPort,
        ),
        onError: mainReceivePort.sendPort,
        onExit: mainReceivePort.sendPort,
      ).then(
        (spawned) {
          if (isStopping) {
            spawned.kill(priority: Isolate.immediate);
          } else {
            isolate = spawned;
          }
        },
        onError: (Object error, StackTrace stackTrace) {
          closeMainPort();
          failProxy(error, stackTrace);
        },
      ),
    );

    return proxyRef;
  }
}

Future<void> _isolateWorkerEntry<Msg extends RequestMessage<Msg>>(
  _WorkerInit<Msg> init,
) async {
  await Future<void>.delayed(Duration.zero);

  final workerReceivePort = ReceivePort();
  var isWorkerClosed = false;

  void closeWorker() {
    if (isWorkerClosed) {
      return;
    }

    isWorkerClosed = true;
    workerReceivePort.close();
    Isolate.exit();
  }

  final workerSystem = ActorSystem();

  final workerActor = workerSystem.spawn<Msg>(
    init.name,
    init.factory,
  );

  final lifecycleWatcher =
      workerSystem.spawn<ActorTerminated<Msg>>('LifecycleWatcher', (ctx) {
    return Behavior<ActorTerminated<Msg>>((signal) {
      try {
        switch (signal.reason) {
          case Crashed(:final error, :final stackTrace):
            init.mainPort.send(_IsolateCrashed(error, stackTrace));
            break;

          case StoppedGracefully():
            break;

          case ForcefullyStopped():
            init.mainPort.send(const _IsolateCompleted());
            break;
        }
      } finally {
        closeWorker();
      }

      return Behavior.stopped();
    });
  });

  workerSystem.watch(
    watcher: lifecycleWatcher,
    target: workerActor,
    onTerminated: (signal) => signal,
  );

  init.mainPort.send(_IsolateReady(workerReceivePort.sendPort));

  workerReceivePort.listen((raw) {
    if (raw is _ShutdownIsolate) {
      workerSystem.stop(workerActor);
      closeWorker();
    } else if (raw is _RemoteEnvelope) {
      final payload = raw.payload as Msg;
      if (raw.replyPort != null) {
        final replyBridge = workerSystem.spawn<Object?>(
          'ReplyBridge',
          (ctx) {
            return Behavior<Object?>((reply) {
              raw.replyPort!.send(reply);
              return Behavior.stopped();
            });
          },
        );

        final patchedMsg = payload.withReplyTo(replyBridge);
        workerSystem.send(workerActor, patchedMsg);
      } else {
        workerSystem.send(workerActor, payload);
      }
    }
  });
}

final class _IsolateCompleted {
  const _IsolateCompleted();
}

final class _IsolateCrashed {
  final Object error;
  final StackTrace stackTrace;

  const _IsolateCrashed(this.error, this.stackTrace);
}

final class _IsolateReady {
  final SendPort workerPort;

  const _IsolateReady(this.workerPort);
}

final class _ProxyCrashSignal {
  final Object error;
  final StackTrace stackTrace;

  const _ProxyCrashSignal(this.error, this.stackTrace);
}

final class _RemoteEnvelope<Msg> {
  final Msg payload;
  final SendPort? replyPort;

  const _RemoteEnvelope(this.payload, [this.replyPort]);
}

final class _ShutdownIsolate {
  const _ShutdownIsolate();
}

final class _WorkerInit<Msg extends RequestMessage<Msg>> {
  final String name;
  final BehaviorFactory<Msg> factory;
  final SendPort mainPort;

  const _WorkerInit({
    required this.name,
    required this.factory,
    required this.mainPort,
  });
}
