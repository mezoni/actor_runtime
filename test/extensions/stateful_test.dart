import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/stateful.dart';
import 'package:test/test.dart';

void main() {
  group('StatefulBehavior & selectState', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    test(
        '1. Emits initial snapshot, deduplicates unchanged states, and completes on stop',
        () {
      final observed = <int>[];
      var completed = false;

      final counter = kit.system.spawnStateful<String, int>(
        'Counter',
        initialState: 10,
        onCommand: (ctx, state, cmd) {
          if (cmd == 'inc') return state + 1;
          if (cmd == 'noop') return state;
          return state;
        },
      );

      final sub = counter.subscribeState<int>(
        kit.system,
        ActorObserver(
          onData: observed.add,
          onComplete: () => completed = true,
        ),
      );
      kit.flush();

      expect(observed, [10]);

      kit.system.send(counter, 'noop');
      kit.system.send(counter, 'inc');
      kit.flush();

      expect(observed, [10, 11]);
      expect(completed, isFalse);

      kit.system.stop(counter);
      expect(completed, isTrue);
      sub.unsubscribe();
    });

    test(
        '2. selectState & toSelectedStream notify only when selected slice changes',
        () async {
      final selectedNames = <String>[];
      final selectedCounts = <int>[];

      final store =
          kit.system.spawnStateful<String, ({String name, int count})>(
        'Store',
        initialState: (name: 'Alice', count: 0),
        onCommand: (ctx, state, cmd) {
          if (cmd == 'inc') return (name: state.name, count: state.count + 1);
          if (cmd == 'rename') return (name: 'Bob', count: state.count);
          return state;
        },
      );

      final nameSub = store.selectState<({String name, int count}), String>(
        kit.system,
        selector: (s) => s.name,
        observer: ActorObserver(onData: selectedNames.add),
      );

      final countStreamSub = store
          .toSelectedStream<({String name, int count}), int>(
            kit.system,
            selector: (s) => s.count,
          )
          .listen(selectedCounts.add);

      kit.flush();

      // Increment count twice -> name does NOT re-emit
      kit.system.send(store, 'inc');
      kit.system.send(store, 'inc');
      // Rename -> count does NOT re-emit
      kit.system.send(store, 'rename');
      kit.flush();

      await Future<void>.delayed(Duration.zero);

      expect(selectedNames, ['Alice', 'Bob']);
      expect(selectedCounts, [0, 1, 2]);

      nameSub.unsubscribe();
      await countStreamSub.cancel();
    });

    test(
        '3. Before: respects replayCurrent=false and emitOnlyOnChange=false flags',
        () {
      final observed = <int>[];

      final counter = kit.system.spawnStateful<String, int>(
        'NonReplayCounter',
        initialState: 5,
        replayCurrent: false,
        emitOnlyOnChange: false,
        onCommand: (ctx, state, cmd) => cmd == 'same' ? state : state + 1,
      );

      final sub = counter.subscribeState<int>(
        kit.system,
        ActorObserver(onData: observed.add),
      );
      kit.flush();

      // No initial snapshot emitted when replayCurrent=false
      expect(observed, isEmpty);

      // Unchanged state IS emitted when emitOnlyOnChange=false
      kit.system.send(counter, 'same');
      kit.system.send(counter, 'inc');
      kit.flush();

      expect(observed, [5, 6]);
      sub.unsubscribe();
    });

    test(
        '4. During: isolates duplicate ActorObserver registrations and handles re-entrant unsubscribe inside onData',
        () {
      final sharedLog = <int>[];
      final sharedObserver = ActorObserver<int>(onData: sharedLog.add);

      final counter = kit.system.spawnStateful<String, int>(
        'ReEntrantCounter',
        initialState: 1,
        onCommand: (ctx, state, cmd) => cmd == 'inc' ? state + 1 : state,
      );

      final sub1 = counter.subscribeState<int>(kit.system, sharedObserver);
      final sub2 = counter.subscribeState<int>(kit.system, sharedObserver);

      late ActorSubscription oneShotSub;
      final oneShotValues = <int>[];
      oneShotSub = counter.subscribeState<int>(
        kit.system,
        ActorObserver(
          onData: (v) {
            oneShotValues.add(v);
            oneShotSub.unsubscribe();
          },
        ),
      );
      kit.flush();

      expect(sharedLog, [1, 1]);
      expect(oneShotValues, [1]);
      expect(oneShotSub.isDisposed, isTrue);

      // Unsubscribe sub1 only -> sub2 keeps receiving updates
      sub1.unsubscribe();
      kit.system.send(counter, 'inc');
      kit.flush();

      expect(sharedLog, [1, 1, 2]);
      expect(oneShotValues, [1]);

      sub2.unsubscribe();
    });

    test(
        '5. After: late subscription on terminated actor completes immediately without DeadLetters',
        () async {
      final counter = kit.system.spawnStateful<String, int>(
        'StoppedCounter',
        initialState: 0,
        onCommand: (ctx, state, _) => state,
      );
      kit.system.stop(counter);
      kit.flush();

      var completed = false;
      final lateSub = counter.subscribeState<int>(
        kit.system,
        ActorObserver(
          onData: (_) => fail('Should not emit data after termination'),
          onComplete: () => completed = true,
        ),
      );

      expect(completed, isTrue);
      expect(lateSub.isDisposed, isTrue);

      final streamEvents =
          await counter.toStateStream<int>(kit.system).toList();
      expect(streamEvents, isEmpty);
      expect(kit.logs.where((l) => l.contains('[DeadLetter]')), isEmpty);
    });

    test(
        '6. Lifecycle: child stateful actor stops with parent and runs onStop before completing observers',
        () {
      final order = <String>[];

      final parent = kit.system.spawn<String>('Parent', (ctx) {
        final child = ctx.spawnStateful<String, int>(
          'ChildState',
          initialState: 0,
          onCommand: (cCtx, s, _) => s + 1,
          onStop: () => order.add('child:onStop'),
        );

        child.subscribeState<int>(
          ctx.system,
          ActorObserver(
            onData: (_) {},
            onComplete: () => order.add('observer:onComplete'),
          ),
        );

        return Behavior.same();
      });
      kit.flush();

      kit.system.stop(parent);
      kit.flush();

      expect(order, ['child:onStop', 'observer:onComplete']);
    });
  });
}
