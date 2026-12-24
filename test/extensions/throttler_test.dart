import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/throttler.dart';
import 'package:test/test.dart';

void main() {
  group('ActorThrottler (Before / During / After)', () {
    late ActorTestKit kit;

    setUp(() {
      kit = ActorTestKit();
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    test(
        '1. Before: validates arguments and terminates immediately if target is already dead',
        () {
      final target = kit.createProbe<String>('Target');
      final watcher = kit.createProbe<String>('Watcher');

      expect(
        () => kit.system.spawnThrottler<String>(
          'InvalidMax',
          target: target.ref,
          maxMessages: 0,
          perDuration: const Duration(milliseconds: 100),
        ),
        throwsArgumentError,
      );
      expect(
        () => kit.system.spawnThrottler<String>(
          'InvalidDuration',
          target: target.ref,
          maxMessages: 1,
          perDuration: Duration.zero,
        ),
        throwsArgumentError,
      );
      expect(
        () => kit.system.spawnThrottler<String>(
          'InvalidBuffer',
          target: target.ref,
          maxMessages: 1,
          perDuration: const Duration(milliseconds: 100),
          bufferCapacity: 0,
        ),
        throwsArgumentError,
      );

      // Stop target BEFORE spawning throttler
      kit.system.stop(target.ref);
      kit.flush();

      final throttler = kit.system.spawnThrottler<String>(
        'DeadTargetLimiter',
        target: target.ref,
        maxMessages: 2,
        perDuration: const Duration(milliseconds: 100),
      );
      watcher.watch(throttler);
      kit.flush();

      watcher.expectTerminated(throttler);
    });

    test(
        '2. During: forwards initial burst immediately and paces excess messages across time windows',
        () {
      final target = kit.createProbe<String>('Target');
      final throttler = kit.system.spawnThrottler<String>(
        'Limiter',
        target: target.ref,
        maxMessages: 2,
        perDuration: const Duration(milliseconds: 100),
      );

      for (var i = 1; i <= 5; i++) {
        kit.system.send(throttler, 'm$i');
      }
      kit.flush();

      expect(target.expectMessage<String>(), 'm1');
      expect(target.expectMessage<String>(), 'm2');
      target.expectNoMessage();

      kit.advanceTime(const Duration(milliseconds: 100));
      expect(target.expectMessage<String>(), 'm3');
      expect(target.expectMessage<String>(), 'm4');
      target.expectNoMessage();

      kit.advanceTime(const Duration(milliseconds: 100));
      expect(target.expectMessage<String>(), 'm5');
      target.expectNoMessage();
    });

    test(
        '3. During (Overflow: dropNew): discards incoming messages once buffer is full',
        () {
      final target = kit.createProbe<String>('Target');
      final throttler = kit.system.spawnThrottler<String>(
        'DropNewLimiter',
        target: target.ref,
        maxMessages: 1,
        perDuration: const Duration(milliseconds: 100),
        bufferCapacity: 2,
        overflowPolicy: ThrottleOverflowPolicy.dropNew,
      );

      // m1 passes immediately; m2, m3 enter buffer; m4 is dropped
      for (var i = 1; i <= 4; i++) {
        kit.system.send(throttler, 'm$i');
      }
      kit.flush();

      expect(target.expectMessage<String>(), 'm1');
      target.expectNoMessage();

      kit.advanceTime(const Duration(milliseconds: 100));
      expect(target.expectMessage<String>(), 'm2');

      kit.advanceTime(const Duration(milliseconds: 100));
      expect(target.expectMessage<String>(), 'm3');

      kit.advanceTime(const Duration(milliseconds: 100));
      target.expectNoMessage();
    });

    test(
        '4. During (Overflow: dropOldest): evicts oldest buffered message to admit newest',
        () {
      final target = kit.createProbe<String>('Target');
      final throttler = kit.system.spawnThrottler<String>(
        'DropOldestLimiter',
        target: target.ref,
        maxMessages: 1,
        perDuration: const Duration(milliseconds: 100),
        bufferCapacity: 2,
        overflowPolicy: ThrottleOverflowPolicy.dropOldest,
      );

      for (var i = 1; i <= 4; i++) {
        kit.system.send(throttler, 'm$i');
      }
      kit.flush();

      expect(target.expectMessage<String>(), 'm1');
      target.expectNoMessage();

      kit.advanceTime(const Duration(milliseconds: 100));
      expect(target.expectMessage<String>(), 'm3');

      kit.advanceTime(const Duration(milliseconds: 100));
      expect(target.expectMessage<String>(), 'm4');
    });

    test(
        '5. During (Overflow: throwError): crashes throttler on buffer overflow',
        () {
      final target = kit.createProbe<String>('Target');
      final watcher = kit.createProbe<String>('Watcher');

      final throttler = kit.system.spawnThrottler<String>(
        'CrashOnOverflowLimiter',
        target: target.ref,
        maxMessages: 1,
        perDuration: const Duration(milliseconds: 100),
        bufferCapacity: 1,
        overflowPolicy: ThrottleOverflowPolicy.throwError,
      );
      watcher.watch(throttler);

      kit.system.send(throttler, 'm1'); // forwarded immediately
      kit.system.send(throttler, 'm2'); // buffered (capacity 1)
      kit.system
          .send(throttler, 'm3'); // overflows -> throws StateError -> stops
      kit.flush();

      expect(target.expectMessage<String>(), 'm1');
      watcher.expectTerminated(throttler);
    });

    test(
        '6. After: stopping target terminates throttler and cancels refill timer without DeadLetters',
        () {
      final target = kit.createProbe<String>('Target');
      final watcher = kit.createProbe<String>('Watcher');

      final throttler = kit.system.spawnThrottler<String>(
        'AutoStopLimiter',
        target: target.ref,
        maxMessages: 1,
        perDuration: const Duration(milliseconds: 100),
      );
      watcher.watch(throttler);

      // Send 2 messages -> m2 is buffered and a 100ms refill timer is active
      kit.system.send(throttler, 'm1');
      kit.system.send(throttler, 'm2');
      kit.flush();
      expect(target.expectMessage<String>(), 'm1');

      // Stop target while timer is still pending
      kit.system.stop(target.ref);
      kit.flush();
      watcher.expectTerminated(throttler);

      kit.logs.clear();

      // Advance past the 100ms timer -> cancelled timer must NOT fire DeadLetter
      kit.advanceTime(const Duration(milliseconds: 150));
      expect(kit.logs.where((l) => l.contains('[DeadLetter]')), isEmpty);
    });

    test(
        '7. Context extension: child throttler stops automatically when parent stops',
        () {
      final target = kit.createProbe<String>('Target');
      final watcher = kit.createProbe<String>('Watcher');
      late ActorRef<String> childThrottler;

      final parent = kit.system.spawn<String>('Parent', (ctx) {
        childThrottler = ctx.spawnThrottler<String>(
          'ChildLimiter',
          target: target.ref,
          maxMessages: 1,
          perDuration: const Duration(milliseconds: 100),
        );
        return Behavior.same();
      });

      kit.flush();
      watcher.watch(childThrottler);

      kit.system.send(childThrottler, 'ping');
      kit.flush();
      expect(target.expectMessage<String>(), 'ping');

      kit.system.stop(parent);
      kit.flush();
      watcher.expectTerminated(childThrottler);
    });
  });
}
