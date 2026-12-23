import 'dart:async';
import 'dart:collection';
import 'dart:isolate';

import '../actors.dart';

/// Factory function creating the root [Behavior] inside a dedicated isolate.
typedef RemoteBehaviorFactory<Msg> = Behavior<Msg> Function(
  ActorContext<Msg> ctx,
);

/// Contract for messages handled by actors spawned via
/// [IsolateActorExtension.spawnInIsolate].
///
/// Implementing this interface lets the isolate bridge automatically extract
/// and rebind [replyTo] targets across isolate boundaries without manual
/// `extractReplyTo` / `replaceReplyTo` closures.
abstract interface class IsolateMessage<Msg> {
  /// The reply target expecting a response, or `null` for fire-and-forget
  /// (`tell`) messages.
  ActorRef<Object?>? get replyTo;

  /// Returns a copy of this message with [replyTo] replaced by an
  /// isolate-local bridge reference.
  Msg copyWith(ActorRef<Object?> replyTo);
}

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
  ActorRef<Msg> spawnInIsolate<Msg extends IsolateMessage<Msg>>(
    String name,
    RemoteBehaviorFactory<Msg> factory,
  ) {
    final mainReceivePort = ReceivePort();
    final pendingEnvelopes = ListQueue<_RemoteEnvelope<Msg>>();
    final activeReplyPorts = <ReceivePort>{};

    Isolate? isolate;
    SendPort? workerSendPort;
    var isStopped = false;
    var isFlushScheduled = false;
    var isFlushing = false;

    void cleanup() {
      if (isStopped) {
        return;
      }

      isStopped = true;
      pendingEnvelopes.clear();
      for (final port in activeReplyPorts) {
        port.close();
      }

      activeReplyPorts.clear();
      mainReceivePort.close();
      isolate?.kill(priority: Isolate.immediate);
      isolate = null;
    }

    void flush() {
      isFlushScheduled = false;
      final port = workerSendPort;
      if (isStopped || port == null || isFlushing) {
        return;
      }

      isFlushing = true;
      try {
        while (!isStopped && pendingEnvelopes.isNotEmpty) {
          port.send(pendingEnvelopes.removeFirst());
        }
      } finally {
        isFlushing = false;
      }
    }

    void scheduleFlush() {
      if (isStopped ||
          workerSendPort == null ||
          isFlushScheduled ||
          isFlushing) {
        return;
      }

      isFlushScheduled = true;
      scheduler.schedule(Duration.zero, flush);
    }

    void enqueue(_RemoteEnvelope<Msg> envelope) {
      if (isStopped) {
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
                if (!isStopped) {
                  send(hostReplyRef, reply);
                }
              });

              enqueue(_RemoteEnvelope<Msg>(msg, replyReceiver.sendPort));
            } else {
              enqueue(_RemoteEnvelope<Msg>(msg));
            }

            return Behavior.same();
          },
          onStop: () {
            workerSendPort?.send(const _ShutdownIsolate());
            cleanup();
          },
        );
      },
    );

    final proxyRef = ActorRef<Msg>.castFrom(rawProxyRef);

    void failProxy(Object error, StackTrace stackTrace) {
      cleanup();
      if (activeActors.contains(rawProxyRef)) {
        send(rawProxyRef, _ProxyCrashSignal(error, stackTrace));
      }
    }

    mainReceivePort.listen((message) {
      if (isStopped) {
        return;
      }

      switch (message) {
        case _IsolateReady(:final workerPort):
          workerSendPort = workerPort;
          scheduleFlush();
          break;

        case _IsolateCompleted():
          cleanup();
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

        case null:
          final error = RemoteError(
            'Isolate "$name" exited unexpectedly without completing',
            '',
          );

          failProxy(error, StackTrace.empty);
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
          if (isStopped) {
            spawned.kill(priority: Isolate.immediate);
          } else {
            isolate = spawned;
          }
        },
        onError: (Object error, StackTrace stackTrace) {
          failProxy(error, stackTrace);
        },
      ),
    );

    return proxyRef;
  }
}

void _isolateWorkerEntry<Msg extends IsolateMessage<Msg>>(
  _WorkerInit<Msg> init,
) {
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

        final patchedMsg = payload.copyWith(replyBridge);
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

final class _WorkerInit<Msg extends IsolateMessage<Msg>> {
  final String name;
  final RemoteBehaviorFactory<Msg> factory;
  final SendPort mainPort;

  const _WorkerInit({
    required this.name,
    required this.factory,
    required this.mainPort,
  });
}
