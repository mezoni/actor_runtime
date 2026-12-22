import 'dart:async';

import 'package:actor_runtime/extensions/observable.dart';
import 'package:test/test.dart';

void main() {
  group('Observable & MutableObservable', () {
    test('exposes initial value and notifies listeners synchronously on change',
        () {
      final observable = MutableObservable<int>(10);
      final received = <int>[];

      expect(observable.value, 10);

      observable.listen(received.add);
      observable.value = 20;
      observable.value = 30;

      // Synchronous delivery without waiting for microtasks.
      expect(observable.value, 30);
      expect(received, [20, 30]);

      observable.dispose();
    });

    test('skips notification when assigned an equal value', () {
      final observable = MutableObservable<String>('initial');
      var callCount = 0;

      observable.listen((_) => callCount++);
      observable.value = 'initial';
      observable.value = 'updated';
      observable.value = 'updated';

      expect(callCount, 1);
      observable.dispose();
    });

    test('fireImmediately invokes listener synchronously with current value',
        () {
      final observable = MutableObservable<int>(42);
      final received = <int>[];

      observable.listen(received.add, fireImmediately: true);
      expect(received, [42]);

      observable.value = 100;
      expect(received, [42, 100]);

      observable.dispose();
    });

    test(
        'disposer unregisters listener and handles self-unsubscription during dispatch',
        () {
      final observable = MutableObservable<int>(0);
      final log = <String>[];

      late void Function() disposeFirst;
      disposeFirst = observable.listen((val) {
        log.add('first:$val');
        if (val == 1) {
          disposeFirst();
        }
      });

      final disposeSecond = observable.listen((val) {
        log.add('second:$val');
      });

      observable.value = 1;
      expect(log, ['first:1', 'second:1']);

      // First listener unsubscribed itself during dispatch; second remains active.
      observable.value = 2;
      expect(log, ['first:1', 'second:1', 'second:2']);

      disposeSecond();
      observable.value = 3;
      expect(log, ['first:1', 'second:1', 'second:2']);

      observable.dispose();
    });

    test(
        'lazy stream bridges updates, cleans up on cancel, and closes on dispose',
        () async {
      final observable = MutableObservable<int>(0);
      final streamEvents = <int>[];
      var streamDone = false;

      final sub = observable.stream.listen(
        streamEvents.add,
        onDone: () => streamDone = true,
      );

      observable.value = 1;
      observable.value = 2;
      await Future<void>.delayed(Duration.zero);

      expect(streamEvents, [1, 2]);

      // Cancelling stream subscription detaches internal listener; re-subscribing re-attaches it.
      await sub.cancel();
      observable.value = 3;

      final sub2 = observable.stream.listen(
        streamEvents.add,
        onDone: () => streamDone = true,
      );
      observable.value = 4;
      await Future<void>.delayed(Duration.zero);

      expect(streamEvents, [1, 2, 4]);

      observable.dispose();
      await Future<void>.delayed(Duration.zero);

      expect(streamDone, isTrue);
      await sub2.cancel();
    });

    test('dispose is idempotent and prevents further updates or subscriptions',
        () async {
      final observable = MutableObservable<int>(5);
      var listenerCalls = 0;

      observable.listen((_) => listenerCalls++);
      observable.dispose();
      observable.dispose();

      observable.value = 10;
      expect(observable.value, 5);
      expect(listenerCalls, 0);

      // Listening after dispose returns a no-op disposer and does not fire even with fireImmediately.
      var lateCalled = false;
      final disposeLate = observable.listen(
        (_) => lateCalled = true,
        fireImmediately: true,
      );
      expect(lateCalled, isFalse);
      expect(disposeLate, returnsNormally);

      // Accessing stream after dispose returns an already-closed broadcast stream.
      var streamClosed = false;
      observable.stream.listen(null, onDone: () => streamClosed = true);
      await Future<void>.delayed(Duration.zero);
      expect(streamClosed, isTrue);
    });
  });
}
