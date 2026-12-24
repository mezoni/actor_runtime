import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/saga.dart';
import 'package:test/test.dart';

void main() {
  group('ActorSaga (Process Manager & Compensation)', () {
    late ActorSystem system;

    setUp(() {
      system = ActorSystem();
    });

    tearDown(() {
      system.terminateAll();
      expect(system.activeActorCount, 0);
    });

    test('1. Executes all steps sequentially and returns SagaCompleted',
        () async {
      final result = await system.runSaga<int>(
        'HappySaga',
        initialData: 1,
        steps: [
          SagaStep(name: 'Add2', action: (_, v) async => v + 2),
          SagaStep(name: 'Mul10', action: (_, v) async => v * 10),
        ],
      );

      expect(result, isA<SagaCompleted<int>>());
      expect((result as SagaCompleted<int>).data, 30);
    });

    test(
        '2. Compensates completed steps in reverse order when a later step fails',
        () async {
      final log = <String>[];

      final result = await system.runSaga<String>(
        'RollbackSaga',
        initialData: 'tx-1',
        steps: [
          SagaStep(
            name: 'Step1',
            action: (_, id) async {
              log.add('do:1');
              return '$id->1';
            },
            compensate: (_, data) async => log.add('undo:1($data)'),
          ),
          SagaStep(
            name: 'Step2',
            action: (_, id) async {
              log.add('do:2');
              return '$id->2';
            },
            compensate: (_, data) async => log.add('undo:2($data)'),
          ),
          SagaStep(
            name: 'Step3',
            action: (_, id) async {
              log.add('do:3');
              throw StateError('Boom on step 3');
            },
            compensate: (_, data) async => log.add('undo:3($data)'),
          ),
        ],
      );

      expect(result, isA<SagaCompensated<String>>());
      final comp = result as SagaCompensated<String>;
      expect(comp.failedStep, 'Step3');
      // Only steps 1 and 2 are compensated, strictly in reverse order!
      expect(log,
          ['do:1', 'do:2', 'do:3', 'undo:2(tx-1->1->2)', 'undo:1(tx-1->1->2)']);
    });

    test('3. Before: empty steps list completes immediately with initialData',
        () async {
      final result = await system.runSaga<String>(
        'EmptySaga',
        initialData: 'seed',
        steps: const [],
      );

      expect(result, isA<SagaCompleted<String>>());
      expect((result as SagaCompleted<String>).data, 'seed');
      expect(system.activeActorCount, 0);
    });

    test(
        '4. During: handles synchronous action throw and failure on first step with no compensations',
        () async {
      final result = await system.runSaga<int>(
        'SyncFailFirstStep',
        initialData: 42,
        steps: [
          SagaStep(
            name: 'FirstStep',
            action: (_, __) => throw FormatException('sync fail'),
            compensate: (_, __) async => fail('Should not compensate step 1'),
          ),
        ],
      );

      expect(result, isA<SagaCompensated<int>>());
      final comp = result as SagaCompensated<int>;
      expect(comp.failedStep, 'FirstStep');
      expect(comp.error, isA<FormatException>());
      expect(comp.compensatedSteps, isEmpty);
      expect(comp.compensationErrors, isEmpty);
    });

    test(
        '5. During: continues rolling back remaining steps when one compensation fails and records compensationErrors',
        () async {
      final order = <String>[];

      final result = await system.runSaga<int>(
        'PartialRollbackSaga',
        initialData: 0,
        steps: [
          SagaStep(
            name: 'ReserveInventory',
            action: (_, v) async => v + 1,
            compensate: (_, __) async => order.add('compensated:Inventory'),
          ),
          SagaStep(
            name: 'ChargeCard',
            action: (_, v) async => v + 1,
            compensate: (_, __) async {
              order.add('failed_comp:ChargeCard');
              throw StateError('Payment refund gateway down');
            },
          ),
          SagaStep(
            name: 'ShipOrder',
            action: (_, __) async => throw ArgumentError('Invalid address'),
          ),
        ],
      );

      expect(result, isA<SagaCompensated<int>>());
      final comp = result as SagaCompensated<int>;
      expect(comp.failedStep, 'ShipOrder');
      expect(order, ['failed_comp:ChargeCard', 'compensated:Inventory']);
      expect(comp.compensatedSteps, ['ReserveInventory']);
      expect(comp.compensationErrors.keys, ['ChargeCard']);
      expect(comp.compensationErrors['ChargeCard'], isA<StateError>());
    });

    test(
        '6. During (Actor CPS): parent actor spawns child saga via ctx.startSaga without Future',
        () async {
      final kit = ActorTestKit();
      addTearDown(kit.disposeAndVerify);

      Future<void> pumpAsyncStep() async {
        kit.flush();
        await Future<void>.delayed(Duration.zero);
        kit.flush();
      }

      final probe = kit.createProbe<String>('Observer');

      final orchestrator = kit.system.spawn<Object>('OrderOrchestrator', (ctx) {
        return Behavior((msg) {
          if (msg == 'place_order') {
            ctx.startSaga<String>(
              'OrderChildSaga',
              initialData: 'ORD-99',
              steps: [
                SagaStep(
                  name: 'StepA',
                  action: (_, id) async => '$id:paid',
                ),
                SagaStep(
                  name: 'StepB',
                  action: (_, id) async => '$id:shipped',
                ),
              ],
              onResult: (res) => res,
            );
            return Behavior.same();
          }

          if (msg is SagaCompleted<String>) {
            ctx.send(probe.ref, 'done:${msg.data}');
            return Behavior.same();
          }

          return Behavior.unhandled();
        });
      });

      kit.system.send(orchestrator, 'place_order');
      await pumpAsyncStep();
      await pumpAsyncStep();

      expect(probe.expectMessage<String>(), 'done:ORD-99:paid:shipped');
    });

    test('7. After: timeout stops saga coordinator and throws TimeoutException',
        () async {
      final kit = ActorTestKit();
      addTearDown(kit.disposeAndVerify);

      final neverCompletes = Completer<int>();

      final sagaFuture = kit.system.runSaga<int>(
        'HangingSaga',
        initialData: 0,
        timeout: const Duration(milliseconds: 100),
        steps: [
          SagaStep(name: 'SlowStep', action: (_, __) => neverCompletes.future),
        ],
      );
      final assertTimeout =
          expectLater(sagaFuture, throwsA(isA<TimeoutException>()));

      kit.flush();
      kit.advanceTime(const Duration(milliseconds: 100));
      await assertTimeout;
      expect(kit.system.activeActorCount, 0);
    });

    test('7. After: timeout stops saga coordinator and throws TimeoutException',
        () async {
      final kit = ActorTestKit();
      addTearDown(kit.disposeAndVerify);

      final neverCompletes = Completer<int>();

      final sagaFuture = kit.system.runSaga<int>(
        'HangingSaga',
        initialData: 0,
        timeout: const Duration(milliseconds: 100),
        steps: [
          SagaStep(name: 'SlowStep', action: (_, __) => neverCompletes.future),
        ],
      );
      final assertTimeout =
          expectLater(sagaFuture, throwsA(isA<TimeoutException>()));

      kit.flush();
      kit.advanceTime(const Duration(milliseconds: 100));
      await assertTimeout;
      expect(kit.system.activeActorCount, 0);
    });
  });
}
