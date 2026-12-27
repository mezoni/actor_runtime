import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/abort_controller.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/task_coordinator.dart';
import 'package:test/test.dart';

void main() {
  group('TaskCoordinator', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    group('BEFORE: preconditions, validation, stopped coordinator', () {
      test(
          '1. throws ArgumentError on negative debounce or non-positive bufferCapacity',
          () {
        expect(
          () => kit.system.spawnTaskCoordinator<String, String>(
            'BadDebounce',
            strategy: TaskCoordinatorStrategy.switchLatest(),
            debounce: const Duration(milliseconds: -1),
            task: (arg, _) async => arg,
          ),
          throwsArgumentError,
        );

        expect(
          () => kit.system.spawnTaskCoordinator<String, String>(
            'BadBuffer',
            strategy: TaskCoordinatorStrategy.enqueue(
              bufferCapacity: 0,
              overflowPolicy: TaskOverflowPolicy.dropNew,
            ),
            task: (arg, _) async => arg,
          ),
          throwsArgumentError,
        );

        expect(
          () => kit.system.spawnTaskCoordinator<String, String>(
            'BadBuffer',
            strategy: TaskCoordinatorStrategy.enqueue(
              bufferCapacity: -1,
              overflowPolicy: TaskOverflowPolicy.dropNew,
            ),
            task: (arg, _) async => arg,
          ),
          throwsArgumentError,
        );
      });

      test(
          '2. trigger and cancel on already stopped coordinator are safely ignored',
          () {
        var executed = 0;
        final coordinator = kit.system.spawnTaskCoordinator<String, String>(
          'StoppedCoord',
          strategy: TaskCoordinatorStrategy.drop(),
          task: (arg, _) async {
            executed++;
            return arg;
          },
        );

        coordinator.stop();
        kit.flush();
        expect(kit.system.activeActorCount, 0);

        coordinator.trigger('late');
        coordinator.cancel();
        kit.flush();

        expect(executed, 0);
      });
    });

    group('DURING: drop, switchLatest, enqueue, errors, reentrancy', () {
      test(
          '3. drop: ignores concurrent triggers while running and unlocks after completion',
          () async {
        final completers = <String, Completer<String>>{};
        final started = <String>[];
        final dropped = <String>[];
        final done = <String>[];

        final coordinator = kit.system.spawnTaskCoordinator<String, String>(
          'DropCoord',
          strategy: TaskCoordinatorStrategy.drop(),
          task: (arg, _) {
            started.add(arg);
            final c = Completer<String>();
            completers[arg] = c;
            return c.future;
          },
          onDone: (res, arg) => done.add('$arg:$res'),
          onDropped: dropped.add,
        );

        coordinator.trigger('first');
        kit.flush();

        coordinator.trigger('second');
        coordinator.trigger('third');
        kit.flush();

        expect(started, ['first']);
        expect(dropped, ['second', 'third']);

        // Complete first -> unlocks coordinator
        completers['first']!.complete('ok1');
        await pumpEventQueue();
        kit.flush();
        expect(done, ['first:ok1']);

        // Subsequent trigger runs normally
        coordinator.trigger('fourth');
        kit.flush();
        expect(started, ['first', 'fourth']);

        completers['fourth']!.complete('ok4');
        await pumpEventQueue();
        kit.flush();
        expect(done, ['first:ok1', 'fourth:ok4']);
      });

      test('4. drop: also drops triggers arriving during debounce window', () {
        final started = <String>[];
        final dropped = <String>[];

        final coordinator = kit.system.spawnTaskCoordinator<String, String>(
          'DropDebounceCoord',
          strategy: TaskCoordinatorStrategy.drop(),
          debounce: const Duration(milliseconds: 100),
          task: (arg, _) async {
            started.add(arg);
            return arg;
          },
          onDropped: dropped.add,
        );

        coordinator.trigger('a');
        kit.flush();
        kit.advanceTime(const Duration(milliseconds: 40));

        coordinator.trigger('b');
        kit.flush();

        expect(dropped, ['b']);
        expect(started, isEmpty);

        kit.advanceTime(const Duration(milliseconds: 60));
        expect(started, ['a']);
      });

      test(
          '5. switchLatest: debounces rapid triggers and aborts superseded in-flight tasks',
          () async {
        final signals = <String, AbortSignal>{};
        final completers = <String, Completer<String>>{};
        final done = <String>[];

        final coordinator = kit.system.spawnTaskCoordinator<String, String>(
          'SearchCoord',
          strategy: TaskCoordinatorStrategy.switchLatest(),
          debounce: const Duration(milliseconds: 50),
          task: (query, signal) {
            signals[query] = signal;
            final c = Completer<String>();
            completers[query] = c;
            return c.future;
          },
          onDone: (res, query) => done.add('$query->$res'),
        );

        // Rapid typing before debounce expires -> "d" is superseded before even starting
        coordinator.trigger('d');
        kit.flush();
        kit.advanceTime(const Duration(milliseconds: 20));

        coordinator.trigger('da');
        kit.flush();
        kit.advanceTime(const Duration(milliseconds: 50));

        expect(signals.keys, ['da']);
        expect(signals['da']!.isAborted, isFalse);

        // User types "dart" while "da" is still in-flight -> "da" signal is aborted
        coordinator.trigger('dart');
        kit.flush();
        expect(signals['da']!.isAborted, isTrue);

        kit.advanceTime(const Duration(milliseconds: 50));
        expect(signals.keys, ['da', 'dart']);

        // Fast "dart" completes first
        completers['dart']!.complete('dart_hits');
        await pumpEventQueue();
        kit.flush();
        expect(done, ['dart->dart_hits']);

        // Slow stale "da" completes later -> ignored completely
        completers['da']!.complete('stale_da_hits');
        await pumpEventQueue();
        kit.flush();
        expect(done, ['dart->dart_hits']);
      });

      test(
          '6. enqueue: executes all triggers sequentially in strict FIFO order',
          () async {
        final completers = <String, Completer<String>>{};
        final started = <String>[];
        final done = <String>[];

        final coordinator = kit.system.spawnTaskCoordinator<String, String>(
          'QueueCoord',
          strategy: TaskCoordinatorStrategy.enqueue(
            bufferCapacity: 16,
            overflowPolicy: TaskOverflowPolicy.throwError,
          ),
          task: (item, _) {
            started.add(item);
            final c = Completer<String>();
            completers[item] = c;
            return c.future;
          },
          onDone: (res, item) => done.add('$item:$res'),
        );

        coordinator.trigger('step-1');
        coordinator.trigger('step-2');
        coordinator.trigger('step-3');
        kit.flush();

        // Only step-1 has started; step-2 and step-3 wait in queue
        expect(started, ['step-1']);

        completers['step-1']!.complete('ok1');
        await pumpEventQueue();
        kit.flush();
        expect(done, ['step-1:ok1']);
        expect(started, ['step-1', 'step-2']);

        completers['step-2']!.complete('ok2');
        await pumpEventQueue();
        kit.flush();
        expect(done, ['step-1:ok1', 'step-2:ok2']);
        expect(started, ['step-1', 'step-2', 'step-3']);

        completers['step-3']!.complete('ok3');
        await pumpEventQueue();
        kit.flush();
        expect(done, ['step-1:ok1', 'step-2:ok2', 'step-3:ok3']);
      });

      test(
          '7a. enqueue (throwError): crashes coordinator with StateError when bufferCapacity is exceeded',
          () {
        final completers = <String, Completer<String>>{};

        final coordinator = kit.system.spawnTaskCoordinator<String, String>(
          'OverflowThrowCoord',
          strategy: TaskCoordinatorStrategy.enqueue(
            bufferCapacity: 1,
            overflowPolicy: TaskOverflowPolicy.throwError,
          ),
          task: (item, _) {
            final c = Completer<String>();
            completers[item] = c;
            return c.future;
          },
        );

        coordinator.trigger('running');
        coordinator.trigger('queued_1');
        // Second queued item exceeds bufferCapacity: 1 -> throws StateError inside actor
        coordinator.trigger('overflow_2');
        kit.flush();

        // Unhandled StateError terminates the coordinator actor cleanly
        expect(kit.system.activeActorCount, 0);
      });

      test(
          '7b. enqueue (dropNew): discards new triggers when buffer is full and keeps coordinator alive',
          () async {
        final completers = <String, Completer<String>>{};
        final started = <String>[];
        final dropped = <String>[];
        final done = <String>[];

        final coordinator = kit.system.spawnTaskCoordinator<String, String>(
          'DropNewQueueCoord',
          strategy: TaskCoordinatorStrategy.enqueue(
            bufferCapacity: 1,
            overflowPolicy: TaskOverflowPolicy.dropNew,
          ),
          task: (item, _) {
            started.add(item);
            final c = Completer<String>();
            completers[item] = c;
            return c.future;
          },
          onDone: (res, item) => done.add('$item:$res'),
          onDropped: dropped.add,
        );

        coordinator.trigger('running');
        coordinator.trigger('queued_1');
        coordinator.trigger('overflow_2');
        coordinator.trigger('overflow_3');
        kit.flush();

        expect(started, ['running']);
        expect(dropped, ['overflow_2', 'overflow_3']);
        expect(kit.system.activeActorCount, 1);

        completers['running']!.complete('ok_run');
        await pumpEventQueue();
        kit.flush();

        completers['queued_1']!.complete('ok_q1');
        await pumpEventQueue();
        kit.flush();

        expect(done, ['running:ok_run', 'queued_1:ok_q1']);
      });

      test(
          '7c. enqueue (dropOldest): evicts oldest queued trigger and invokes onDropped for it',
          () async {
        final completers = <String, Completer<String>>{};
        final started = <String>[];
        final dropped = <String>[];
        final done = <String>[];

        final coordinator = kit.system.spawnTaskCoordinator<String, String>(
          'DropOldestQueueCoord',
          strategy: TaskCoordinatorStrategy.enqueue(
            bufferCapacity: 1,
            overflowPolicy: TaskOverflowPolicy.dropOldest,
          ),
          task: (item, _) {
            started.add(item);
            final c = Completer<String>();
            completers[item] = c;
            return c.future;
          },
          onDone: (res, item) => done.add('$item:$res'),
          onDropped: dropped.add,
        );

        coordinator.trigger('running');
        coordinator.trigger('queued_1');
        coordinator.trigger('newest_2');
        kit.flush();

        expect(started, ['running']);
        expect(dropped, ['queued_1']);
        expect(kit.system.activeActorCount, 1);

        completers['running']!.complete('ok_run');
        await pumpEventQueue();
        kit.flush();

        expect(started, ['running', 'newest_2']);

        completers['newest_2']!.complete('ok_new2');
        await pumpEventQueue();
        kit.flush();

        expect(done, ['running:ok_run', 'newest_2:ok_new2']);
      });

      test(
          '8. handles task errors via onError, ignores stale errors, and drains next queued item',
          () async {
        final completers = <String, Completer<String>>{};
        final errors = <String>[];
        final done = <String>[];

        final coordinator = kit.system.spawnTaskCoordinator<String, String>(
          'ErrorCoord',
          strategy: TaskCoordinatorStrategy.enqueue(
            bufferCapacity: 16,
            overflowPolicy: TaskOverflowPolicy.throwError,
          ),
          task: (item, _) {
            final c = Completer<String>();
            completers[item] = c;
            return c.future;
          },
          onDone: (res, item) => done.add('$item:$res'),
          onError: (err, _, item) => errors.add('$item:$err'),
        );

        coordinator.trigger('bad');
        coordinator.trigger('good');
        kit.flush();

        completers['bad']!.completeError(StateError('boom'));
        await pumpEventQueue();
        kit.flush();

        expect(errors.single, contains('bad:Bad state: boom'));
        // Next item in queue still runs after error
        completers['good']!.complete('recovered');
        await pumpEventQueue();
        kit.flush();
        expect(done, ['good:recovered']);
      });
    });

    group('AFTER: cancel(), stop(), parent termination, zero leaks', () {
      test('9. reentrancy: triggering next task inside onDone works cleanly',
          () async {
        final done = <String>[];
        late TaskCoordinator<String, String> coordinator;

        coordinator = kit.system.spawnTaskCoordinator<String, String>(
          'ReentrantCoord',
          strategy: const TaskCoordinatorStrategy.drop(),
          task: (arg, _) async => '${arg}_ok',
          onDone: (res, arg) {
            done.add(res);
            if (arg == 'first') {
              coordinator.trigger('second');
            }
          },
        );

        coordinator.trigger('first');
        kit.flush();
        await pumpEventQueue();
        kit.flush();
        await pumpEventQueue();
        kit.flush();

        expect(done, ['first_ok', 'second_ok']);
      });

      test(
          '10. cancel() aborts active task, clears queue, and ignores late completion',
          () async {
        final completers = <String, Completer<String>>{};
        final signals = <String, AbortSignal>{};
        final done = <String>[];
        final errors = <String>[];

        final coordinator = kit.system.spawnTaskCoordinator<String, String>(
          'CancelCoord',
          strategy: TaskCoordinatorStrategy.enqueue(
            bufferCapacity: 16,
            overflowPolicy: TaskOverflowPolicy.throwError,
          ),
          task: (item, signal) {
            signals[item] = signal;
            final c = Completer<String>();
            completers[item] = c;
            return c.future;
          },
          onDone: (res, item) => done.add('$item:$res'),
          onError: (err, _, item) => errors.add('$item:$err'),
        );

        coordinator.trigger('t1');
        coordinator.trigger('t2');
        kit.flush();

        coordinator.cancel();
        kit.flush();

        expect(signals['t1']!.isAborted, isTrue);
        expect(signals.containsKey('t2'), isFalse);

        // Late resolution of cancelled task must be ignored
        completers['t1']!.complete('late');
        await pumpEventQueue();
        kit.flush();
        expect(done, isEmpty);
        expect(errors, isEmpty);

        // Coordinator remains alive and ready for fresh triggers
        coordinator.trigger('t3');
        kit.flush();
        completers['t3']!.complete('fresh');
        await pumpEventQueue();
        kit.flush();
        expect(done, ['t3:fresh']);
      });

      test(
          '11. child coordinator spawned via ActorContext aborts active task when parent stops',
          () {
        AbortSignal? capturedSignal;
        final completer = Completer<String>();
        var doneCount = 0;

        final parent = kit.system.spawn<String>(
          'ParentActor',
          (ctx) {
            final childCoord = ctx.spawnTaskCoordinator<String, String>(
              'ChildCoord',
              strategy: TaskCoordinatorStrategy.switchLatest(),
              task: (_, signal) {
                capturedSignal = signal;
                return completer.future;
              },
              onDone: (_, __) => doneCount++,
            );

            return Behavior((msg) {
              if (msg == 'start') {
                childCoord.trigger('work');
              } else if (msg == 'die') {
                return Behavior.stopped();
              }
              return Behavior.same();
            });
          },
        );

        kit.system.send(parent, 'start');
        kit.flush();
        expect(capturedSignal, isNotNull);
        expect(capturedSignal!.isAborted, isFalse);

        // Stopping parent stops child coordinator and triggers onStop -> abort
        kit.system.send(parent, 'die');
        kit.flush();

        expect(capturedSignal!.isAborted, isTrue);
        expect(kit.system.activeActorCount, 0);

        // Late completion after stop does not fire onDone
        completer.complete('after_death');
        kit.flush();
        expect(doneCount, 0);
      });
    });
  });
}

Future<void> pumpEventQueue({int times = 20}) {
  if (times == 0) return Future.value();
  // Use the event loop to allow the microtask queue to finish.
  return Future(() => pumpEventQueue(times: times - 1));
}
