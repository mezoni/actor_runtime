import 'package:meta/meta.dart';

import '_effective_set.dart';
import '_time.dart';
import 'actor_context.dart';
import 'actor_ref.dart';
import 'actor_system.dart';
import 'ask.dart';
import 'behavior.dart';
import 'envelope.dart';
import 'scheduler.dart';
import 'termination.dart';

/// Coordinates request-reply lifecycles (`ask` / `askAsync`), correlation IDs,
/// [Scheduler] timeouts, and `DeathWatch` failure propagation—intercepting
/// actor-to-actor replies directly in `ActorCell` while managing temporary
/// responder actors for external callers.
@internal
final class AskService {
  final _ParentCoordinator _parentCoordinator;
  final _ExternalCoordinator _externalCoordinator;

  AskService({required ActorSystem system})
      : _parentCoordinator = _ParentCoordinator(system: system),
        _externalCoordinator = _ExternalCoordinator(system: system);

  /// Dispatches a typed [message] to [target] and invokes [onDone] upon a
  /// matching reply of type [Res], or [onError] if the request times out,
  /// receives an unexpected payload type, or aborts due to actor termination.
  ///
  /// When [parent] is provided, the reply is correlated by ID and intercepted
  /// directly inside the caller's mailbox without spawning a temporary actor.
  /// When [parent] is `null`, a short-lived responder actor is spawned to
  /// receive the reply.
  void ask<Msg, Res>(
    ActorRef<Msg> target,
    Ask<Msg, Res> message, {
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    required Duration timeout,
    AnyActorRef? parent,
  }) {
    final envelope = Envelope(payload: message);
    if (parent != null) {
      _parentCoordinator.ask(
        parent: parent,
        target: target,
        envelope: envelope,
        onDone: onDone,
        onError: onError,
        timeout: timeout,
      );

      return;
    }

    _externalCoordinator.ask(
      target: target,
      envelope: envelope,
      onDone: onDone,
      onError: onError,
      timeout: timeout,
    );
  }

  /// Inspects an incoming mailbox [message] for [owner] and completes the
  /// corresponding pending request if [message] carries a bound response.
  ///
  /// Returns `true` if [envelope] was recognized as a correlated request-response
  /// reply (including late arrivals after timeout) so [ActorCell] can bypass
  /// normal [Behavior] dispatch; returns `false` otherwise.

  /// Inspects an incoming mailbox [envelope] for [owner] and completes the
  /// corresponding pending request if [envelope] carries a correlated reply.
  ///
  /// Returns `true` if [envelope] was recognized as a correlated request-response
  /// reply (including late arrivals after timeout) so [ActorCell] can bypass
  /// normal [Behavior] dispatch; returns `false` otherwise.

  /// Inspects an incoming mailbox [envelope] for [owner] and completes the
  /// corresponding pending request if [envelope] carries a correlated reply.
  ///
  /// Returns `true` if [envelope] was recognized as a correlated request
  /// response reply (including late arrivals after timeout) so `ActorCell` can
  /// bypass/ normal [Behavior] dispatch; returns `false` otherwise.
  bool tryHandleResponse(AnyActorRef owner, Envelope envelope) {
    final isRequest = EnvelopeAccessor.getIsRequest(envelope);
    if (isRequest) {
      return false;
    }

    final sender = EnvelopeAccessor.getSender(envelope);
    if (sender == null) {
      throw StateError(
        'Ask reply arrived at $owner without a sender.',
      );
    }

    final correlationId = EnvelopeAccessor.getCorrelationId(envelope);
    final reply = EnvelopeAccessor.getReply(envelope);
    if (correlationId == null || reply == null) {
      return false;
    }

    _parentCoordinator.handleResponse(
      owner,
      correlationId,
      reply,
    );

    return true;
  }
}

abstract base class _AskEntry<Res> {
  final AnyActorRef target;
  final void Function(Res response) onDone;
  final void Function(Object error, StackTrace stackTrace) onError;

  _AskEntry({
    required this.target,
    required this.onDone,
    required this.onError,
  });

  void deliverPayload(Object? payload) {
    if (payload is! AskReply) {
      onError(
        StateError(
          'Expected AskReply from $target, but received ${payload.runtimeType}: $payload',
        ),
        StackTrace.current,
      );

      return;
    }

    switch (payload) {
      case AskReplySuccess(:final value):
        _deliverSuccess(value);

      case AskReplyFailure(:final error, :final stackTrace):
        _deliverFailure(error, stackTrace);
    }
  }

  void _deliverFailure(Object error, StackTrace stackTrace) {
    onError(error, stackTrace);
  }

  void _deliverSuccess(Object? value) {
    if (value is Res) {
      onDone(value);
      return;
    }

    onError(
      StateError(
        'Expected reply of type $Res from $target, but received ${value.runtimeType}: $value',
      ),
      StackTrace.current,
    );
  }
}

final class _ExternalCoordinator {
  final ActorSystem _system;
  final EffectiveSet<_ExternalEntry<Object?, Object?>> _entries =
      EffectiveSet();

  _ExternalCoordinator({required ActorSystem system}) : _system = system;

  void ask<Msg, Res>({
    required ActorRef<Msg> target,
    required Envelope envelope,
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    required Duration? timeout,
  }) {
    final entry = _ExternalEntry<Msg, Res>(
      target: target,
      onDone: onDone,
      onError: onError,
      timeout: timeout,
    );

    _entries.add(entry);
    final tempActor = _system.spawn<Object?>(
      'AskTemp_${target.name}',
      (ctx) {
        return _buildTempBehavior(ctx, entry);
      },
      idleTimeout: timeout,
    );

    entry.unwatchTemp = _system.onTerminated(
      tempActor,
      (dead, reason) {
        _onTempTerminated(entry, reason);
      },
    );

    EnvelopeAccessor.setSender(envelope, tempActor);
    _system.sendEnvelope(target, envelope);
  }

  Behavior<Object?> _buildTempBehavior<Msg, Res>(
    ActorContext<Object?> tempCtx,
    _ExternalEntry<Msg, Res> entry,
  ) {
    tempCtx.watch<Msg>(
      target: entry.typedTarget,
      onTerminated: (signal) {
        return _ExternalTargetTerminated(signal);
      },
    );

    return Behavior((msg) {
      return _onTempMessage(entry, msg);
    });
  }

  Behavior<Object?> _onTempMessage<Msg, Res>(
    _ExternalEntry<Msg, Res> entry,
    Object? msg,
  ) {
    if (!_entries.remove(entry)) {
      return Behavior.stopped();
    }

    entry.unwatchTemp?.call();
    if (msg is _ExternalTargetTerminated) {
      entry.onError(
        StateError(
          'Target actor ${msg.signal.ref} terminated before replying (${msg.signal.reason})',
        ),
        StackTrace.current,
      );

      return Behavior.stopped();
    }

    if (msg is! AskReply) {
      entry.onError(
        StateError(
          'Expected bound response envelope from ${entry.target}, but received ${msg.runtimeType}: $msg',
        ),
        StackTrace.current,
      );

      return Behavior.stopped();
    }

    entry.deliverPayload(msg);
    return Behavior.stopped();
  }

  void _onTempTerminated<Msg, Res>(
    _ExternalEntry<Msg, Res> entry,
    TerminationReason reason,
  ) {
    if (!_entries.remove(entry)) {
      return;
    }

    if (reason is ForcefullyStopped && reason.cause == StopCause.idleTimeout) {
      entry.onError(
        TimeoutException(
          'Actor ${entry.target} did not respond within ${entry.timeout}',
        ),
        StackTrace.current,
      );

      return;
    }

    entry.onError(
      StateError('Ask aborted because temporary actor terminated ($reason)'),
      StackTrace.current,
    );
  }
}

final class _ExternalEntry<Msg, Res> extends _AskEntry<Res> {
  final ActorRef<Msg> typedTarget;
  final Duration? timeout;

  void Function()? unwatchTemp;

  _ExternalEntry({
    required ActorRef<Msg> target,
    required super.onDone,
    required super.onError,
    required this.timeout,
  })  : typedTarget = target,
        super(target: target);
}

final class _ExternalTargetTerminated {
  final ActorTerminated<Object?> signal;

  const _ExternalTargetTerminated(this.signal);
}

final class _OwnerBucket {
  final Map<int, _ParentAskEntry<Object?>> entries = {};
  void Function()? unwatchOwner;
}

final class _ParentAskEntry<Res> extends _AskEntry<Res> {
  Timer? timer;
  void Function()? unwatchTarget;

  _ParentAskEntry({
    required super.target,
    required super.onDone,
    required super.onError,
  });
}

final class _ParentCoordinator {
  final ActorSystem _system;
  final Scheduler _scheduler;

  int _nextCorrelationId = 0;
  final Map<AnyActorRef, _OwnerBucket> _buckets = {};

  _ParentCoordinator({required ActorSystem system})
      : _system = system,
        _scheduler = system.scheduler;

  void ask<Msg, Res>({
    required AnyActorRef parent,
    required ActorRef<Msg> target,
    required Envelope envelope,
    required void Function(Res response) onDone,
    required void Function(Object error, StackTrace stackTrace) onError,
    required Duration? timeout,
  }) {
    final correlationId = ++_nextCorrelationId;
    final bucket = _ensureBucket(parent);
    final entry = _ParentAskEntry<Res>(
      target: target,
      onDone: onDone,
      onError: onError,
    );

    bucket.entries[correlationId] = entry;
    entry.unwatchTarget = _watchTarget(parent, correlationId, target);
    entry.timer = _scheduleTimeout(parent, correlationId, target, timeout);
    EnvelopeAccessor.setSender(envelope, parent);
    EnvelopeAccessor.setCorrelationId(envelope, correlationId);
    _system.sendEnvelope(target, envelope);
  }

  void handleResponse(
    AnyActorRef owner,
    int correlationId,
    AskReply payload,
  ) {
    final entry = _consumeEntry(owner, correlationId);
    if (entry == null) {
      return;
    }

    entry.deliverPayload(payload);
  }

  _ParentAskEntry<Object?>? _consumeEntry(
      AnyActorRef owner, int correlationId) {
    final bucket = _buckets[owner];
    if (bucket == null) {
      return null;
    }

    final entry = bucket.entries.remove(correlationId);
    if (entry == null) {
      return null;
    }

    final entries = bucket.entries;
    if (entries.isEmpty) {
      _buckets.remove(owner);
      bucket.unwatchOwner?.call();
    }

    _disposeEntry(entry);
    return entry;
  }

  void _disposeEntry(_ParentAskEntry<Object?> entry) {
    entry.timer?.cancel();
    entry.unwatchTarget?.call();
  }

  _OwnerBucket _ensureBucket(AnyActorRef parent) {
    final existing = _buckets[parent];
    if (existing != null) {
      return existing;
    }

    final bucket = _OwnerBucket();
    _buckets[parent] = bucket;
    bucket.unwatchOwner = _system.onTerminated(
      parent,
      _onParentTerminated,
    );

    return bucket;
  }

  void _onParentTerminated(AnyActorRef deadParent, TerminationReason reason) {
    final bucket = _buckets.remove(deadParent);
    if (bucket == null) {
      return;
    }

    final stackTrace = StackTrace.current;
    for (final entry in bucket.entries.values) {
      _disposeEntry(entry);
      entry.onError(
        StateError(
          'Ask aborted because parent actor $deadParent terminated ($reason)',
        ),
        stackTrace,
      );
    }
  }

  void _onTargetTerminated(
    AnyActorRef parent,
    int correlationId,
    AnyActorRef deadTarget,
    TerminationReason reason,
  ) {
    final entry = _consumeEntry(parent, correlationId);
    if (entry == null) {
      return;
    }

    entry.onError(
      StateError(
        'Target actor $deadTarget terminated before replying ($reason)',
      ),
      StackTrace.current,
    );
  }

  void _onTimeout(
    AnyActorRef parent,
    int correlationId,
    AnyActorRef target,
    Duration timeout,
  ) {
    final entry = _consumeEntry(parent, correlationId);
    if (entry == null) {
      return;
    }

    entry.onError(
      TimeoutException('Actor $target did not respond within $timeout'),
      StackTrace.current,
    );
  }

  Timer? _scheduleTimeout(
    AnyActorRef parent,
    int correlationId,
    AnyActorRef target,
    Duration? timeout,
  ) {
    if (timeout == null) {
      return null;
    }

    return _scheduler.schedule(
      timeout,
      () {
        _onTimeout(parent, correlationId, target, timeout);
      },
    );
  }

  void Function() _watchTarget(
    AnyActorRef parent,
    int correlationId,
    AnyActorRef target,
  ) {
    return _system.onTerminated(
      target,
      (dead, reason) {
        _onTargetTerminated(parent, correlationId, dead, reason);
      },
    );
  }
}
