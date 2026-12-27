import 'package:meta/meta.dart';

import '_internal.dart';
import 'actor_ref.dart';
import 'termination.dart';

/// Internal service managing bidirectional DeathWatch subscriptions and
/// delivering unified [TerminationReason] notifications when actors terminate.
///
/// Automatically cleans up reverse-indexed subscriptions when a watching actor
/// stops first, preventing memory leaks and dead-letter notifications.
@internal
final class DeathWatchService {
  final bool Function(AnyActorRef ref) _isAlive;

  final void Function(Object error, StackTrace stackTrace)? _onCallbackError;

  final Map<AnyActorRef, List<_WatchEntry>> _watchers = {};

  final Map<AnyActorRef, Set<AnyActorRef>> _subscriptionsByWatcher = {};

  /// Creates a [DeathWatchService] using [isAlive] to verify active actor
  /// status before registering subscriptions.
  DeathWatchService({
    required bool Function(AnyActorRef ref) isAlive,
    void Function(Object error, StackTrace stackTrace)? onCallbackError,
  })  : _isAlive = isAlive,
        _onCallbackError = onCallbackError;

  /// Removes all active watch subscriptions and reverse-index entries.
  void clear() {
    _watchers.clear();
    _subscriptionsByWatcher.clear();
  }

  /// Purges any outbound subscriptions owned by [target], removes all inbound
  /// watchers monitoring [target], and synchronously invokes their callbacks
  /// with [reason].
  void notifyTerminated(AnyActorRef target, TerminationReason reason) {
    final listeners = _watchers.remove(target);
    _purgeOutboundSubscriptions(target);
    if (listeners == null || listeners.isEmpty) {
      return;
    }

    for (var i = 0; i < listeners.length; i++) {
      final entry = listeners[i];
      final watcher = entry.watcher;
      if (watcher != null) {
        _unlinkWatcherFromTarget(watcher, target);
        if (!_isAlive(watcher)) {
          continue;
        }
      }

      try {
        entry.callback(target, reason);
      } catch (error, stackTrace) {
        _onCallbackError?.call(error, stackTrace);
      }
    }
  }

  /// Registers [callback] to be invoked when [target] terminates, returning an
  /// unsubscribe disposer function.
  ///
  /// - Throws [ArgumentError] if [watcher] is the same actor as [target].
  /// - If [watcher] is provided and has already terminated, returns a no-op
  ///   disposer without registering anything.
  /// - If [target] has already terminated, invokes [callback] immediately with
  ///   [StopCause.manual] and returns a no-op disposer.
  void Function() watch({
    required AnyActorRef target,
    required void Function(AnyActorRef dead, TerminationReason reason) callback,
    AnyActorRef? watcher,
  }) {
    if (watcher != null && watcher == target) {
      throw ArgumentError.value(
        target,
        'target',
        'An actor cannot watch itself.',
      );
    }

    if (watcher != null && !_isAlive(watcher)) {
      return voidCallback;
    }

    if (!_isAlive(target)) {
      try {
        callback(target, const ForcefullyStopped(StopCause.manual));
      } catch (error, stackTrace) {
        _onCallbackError?.call(error, stackTrace);
      }

      return voidCallback;
    }

    final entry = _WatchEntry(watcher, callback);
    _addEntry(target, entry);
    return () {
      _removeEntry(target, entry);
    };
  }

  /// Atomically registers [entry] in both [_watchers] and
  /// [_subscriptionsByWatcher].
  void _addEntry(AnyActorRef target, _WatchEntry entry) {
    (_watchers[target] ??= []).add(entry);
    final watcher = entry.watcher;
    if (watcher != null) {
      (_subscriptionsByWatcher[watcher] ??= {}).add(target);
    }
  }

  /// Removes all outbound subscriptions owned by [watcher] from [_watchers].
  void _purgeOutboundSubscriptions(AnyActorRef watcher) {
    final watchedTargets = _subscriptionsByWatcher.remove(watcher);
    if (watchedTargets == null) {
      return;
    }

    for (final watched in watchedTargets) {
      final list = _watchers[watched];
      if (list != null) {
        list.removeWhere((entry) => entry.watcher == watcher);
        if (list.isEmpty) {
          _watchers.remove(watched);
        }
      }
    }
  }

  /// Atomically removes a single [entry] for [target] and updates the reverse
  /// index if [entry.watcher] has no remaining entries on [target].
  void _removeEntry(AnyActorRef target, _WatchEntry entry) {
    final list = _watchers[target];
    if (list == null) {
      return;
    }

    final removed = list.remove(entry);
    if (!removed) {
      return;
    }

    if (list.isEmpty) {
      _watchers.remove(target);
    }

    final watcher = entry.watcher;
    if (watcher != null &&
        (_watchers[target]?.every((e) => e.watcher != watcher) ?? true)) {
      _unlinkWatcherFromTarget(watcher, target);
    }
  }

  /// Removes [target] from [watcher]'s reverse-index set, cleaning up the set
  /// if it becomes empty.
  void _unlinkWatcherFromTarget(AnyActorRef watcher, AnyActorRef target) {
    final subs = _subscriptionsByWatcher[watcher];
    if (subs == null) {
      return;
    }

    subs.remove(target);
    if (subs.isEmpty) {
      _subscriptionsByWatcher.remove(watcher);
    }
  }
}

final class _WatchEntry {
  final AnyActorRef? watcher;

  final void Function(AnyActorRef, TerminationReason) callback;

  _WatchEntry(this.watcher, this.callback);
}
