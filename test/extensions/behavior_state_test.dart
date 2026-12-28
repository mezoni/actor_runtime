import 'package:actor_runtime/extensions/behavior_state.dart';
import 'package:test/test.dart';

enum _Phase { idle, loading, ready }

void main() {
  group('BehaviorState', () {
    test('exposes initial state and isDisposed flag', () {
      final state = BehaviorState(_Phase.idle);

      expect(state.state, _Phase.idle);
      expect(state.isDisposed, isFalse);
    });

    test(
        'switchState updates state, runs previous onExit, and notifies listeners',
        () {
      final events = <String>[];
      final state = BehaviorState(
        _Phase.idle,
        onExit: () => events.add('exit:idle'),
      );

      state.listen((previous, current) {
        events.add('transition:${previous.name}->${current.name}');
      });

      state.switchState(
        _Phase.loading,
        onExit: () => events.add('exit:loading'),
      );

      expect(state.state, _Phase.loading);
      expect(events, [
        'exit:idle',
        'transition:idle->loading',
      ]);

      state.switchState(_Phase.ready);

      expect(state.state, _Phase.ready);
      expect(events, [
        'exit:idle',
        'transition:idle->loading',
        'exit:loading',
        'transition:loading->ready',
      ]);
    });

    test('switchState is a no-op when transitioning to the same state', () {
      var exitCount = 0;
      var notifyCount = 0;
      final state = BehaviorState(
        _Phase.idle,
        onExit: () => exitCount++,
      );
      state.listen((_, __) => notifyCount++);

      state.switchState(_Phase.idle, onExit: () => exitCount++);

      expect(state.state, _Phase.idle);
      expect(exitCount, 0);
      expect(notifyCount, 0);
    });

    test('listen returns idempotent disposer and supports re-entrant removal',
        () {
      final log = <String>[];
      final state = BehaviorState(_Phase.idle);

      late final void Function() removeSecond;
      final removeFirst = state.listen((prev, curr) {
        log.add('first:${curr.name}');
        removeSecond();
      });
      removeSecond = state.listen((prev, curr) {
        log.add('second:${curr.name}');
      });

      state.switchState(_Phase.loading);
      expect(log, ['first:loading', 'second:loading']);

      log.clear();
      removeFirst();
      removeFirst(); // Idempotent second call

      state.switchState(_Phase.ready);
      expect(log, isEmpty);
    });

    test('dispose runs active onExit once, clears listeners, and locks state',
        () {
      var exitCount = 0;
      var notifyCount = 0;
      final state = BehaviorState(
        _Phase.idle,
        onExit: () => exitCount++,
      );
      state.listen((_, __) => notifyCount++);

      state.switchState(
        _Phase.loading,
        onExit: () => exitCount++,
      );
      expect(exitCount, 1);
      expect(notifyCount, 1);

      state.dispose();
      expect(state.isDisposed, isTrue);
      expect(exitCount, 2);

      // Subsequent dispose and switchState calls have no effect
      state.dispose();
      state.switchState(_Phase.ready, onExit: () => exitCount++);
      expect(state.state, _Phase.loading);
      expect(exitCount, 2);
      expect(notifyCount, 1);

      // Registering a listener after dispose returns a safe no-op disposer
      final lateDisposer = state.listen((_, __) => notifyCount++);
      expect(lateDisposer, returnsNormally);
      expect(notifyCount, 1);
    });
  });
}
