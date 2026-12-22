import 'dart:async';
import 'dart:collection';
import 'dart:isolate';

import '../actors.dart';

void _isolateWorkerEntry<Msg, ReplyMsg>(_WorkerInit<Msg, ReplyMsg> init) {
  final workerReceivePort = ReceivePort();

  var isWorkerClosed = false;

  void closeWorker() {
    if (isWorkerClosed) return;
    isWorkerClosed = true;
    workerReceivePort.close();
    Isolate.exit();
  }

  final workerSystem = ActorSystem();

  final workerActor = workerSystem.spawn<Msg>(
    init.name,
    init.factory,
  );

  // Unified DeathWatch inside the worker isolate captures both graceful stops
  // and crashes with their exact stack traces.
  final lifecycleWatcher =
      workerSystem.spawn<ActorTerminated<Msg>>('LifecycleWatcher', (ctx) {
    return Behavior((signal) {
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

  workerSystem.watch<ActorTerminated<Msg>, Msg>(
    watcher: lifecycleWatcher,
    target: workerActor,
    onTerminated: (signal) {
      return signal;
    },
  );

  // Handshake: send worker's SendPort back to the host isolate
  init.mainPort.send(_IsolateReady(workerReceivePort.sendPort));
  workerReceivePort.listen((raw) {
    if (raw is _ShutdownIsolate) {
      workerSystem.stop(workerActor);
      closeWorker();
    } else if (raw is _RemoteEnvelope<Msg>) {
      if (raw.replyPort != null && init.injectReplyTo != null) {
        final replyBridge = workerSystem.spawn<ReplyMsg>(
          'ReplyBridge',
          (ctx) {
            return Behavior((reply) {
              raw.replyPort!.send(reply);
              return Behavior.stopped();
            });
          },
        );

        final patchedMsg = init.injectReplyTo!(raw.payload, replyBridge);
        workerSystem.send(workerActor, patchedMsg);
      } else {
        workerSystem.send(workerActor, raw.payload);
      }
    }
  });
}

/// Top-level or static factory function executed inside the worker [Isolate].
typedef RemoteBehaviorFactory<Msg> = Behavior<Msg> Function(
    ActorContext<Msg> ctx);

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

final class _WorkerInit<Msg, ReplyMsg> {
  final String name;

  final RemoteBehaviorFactory<Msg> factory;

  final SendPort mainPort;

  final Msg Function(Msg original, ActorRef<ReplyMsg> workerReplyRef)?
      injectReplyTo;

  const _WorkerInit({
    required this.name,
    required this.factory,
    required this.mainPort,
    this.injectReplyTo,
  });
}

extension IsolateActorExtension on ActorSystem {
  /// Synchronously spawns an actor backed by a dedicated physical [Isolate].
  ///
  /// Any crash inside the worker isolate propagates to the host proxy actor
  /// as a standard [Crashed] termination reason for [watch] observers.
  ActorRef<Msg> spawnInIsolate<Msg, ReplyMsg>(
    String name,
    RemoteBehaviorFactory<Msg> factory, {
    ActorRef<ReplyMsg>? Function(Msg msg)? extractReplyTo,
    Msg Function(Msg msg, ActorRef<ReplyMsg> bridgeRef)? replaceReplyTo,
  }) {
    final mainReceivePort = ReceivePort();
    final pendingEnvelopes = ListQueue<_RemoteEnvelope<Msg>>();
    final activeReplyPorts = <ReceivePort>{};
    Isolate? isolate;
    SendPort? workerSendPort;
    var isStopped = false;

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

    void dispatchToWorker(_RemoteEnvelope<Msg> envelope) {
      if (workerSendPort != null) {
        workerSendPort!.send(envelope);
      } else {
        pendingEnvelopes.addLast(envelope);
      }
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
            final hostReplyRef = extractReplyTo?.call(msg);
            if (hostReplyRef != null) {
              final replyReceiver = ReceivePort();
              activeReplyPorts.add(replyReceiver);
              replyReceiver.listen((reply) {
                activeReplyPorts.remove(replyReceiver);
                replyReceiver.close();
                if (!isStopped) {
                  send(hostReplyRef, reply as ReplyMsg);
                }
              });

              dispatchToWorker(
                _RemoteEnvelope<Msg>(msg, replyReceiver.sendPort),
              );
            } else {
              dispatchToWorker(_RemoteEnvelope<Msg>(msg));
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
          while (pendingEnvelopes.isNotEmpty) {
            workerPort.send(pendingEnvelopes.removeFirst());
          }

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
      Isolate.spawn<_WorkerInit<Msg, ReplyMsg>>(
        _isolateWorkerEntry<Msg, ReplyMsg>,
        _WorkerInit<Msg, ReplyMsg>(
          name: name,
          factory: factory,
          mainPort: mainReceivePort.sendPort,
          injectReplyTo: replaceReplyTo,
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
