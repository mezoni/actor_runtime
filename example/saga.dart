import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/saga.dart';

final class CheckoutData {
  final String orderId;
  final bool stockReserved;
  final bool paymentCharged;
  final String? trackingId;

  const CheckoutData({
    required this.orderId,
    this.stockReserved = false,
    this.paymentCharged = false,
    this.trackingId,
  });
}

Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen((log) => print('  $log'));

  final result = await system.runSaga<CheckoutData>(
    'CheckoutSaga',
    initialData: const CheckoutData(orderId: 'ORD-777'),
    steps: [
      // Step 1: Reserve inventory
      SagaStep(
        name: 'ReserveInventory',
        action: (ctx, data) async {
          print('[Step 1] Reserving items for ${data.orderId}');
          return CheckoutData(orderId: data.orderId, stockReserved: true);
        },
        compensate: (ctx, data) async {
          print(
              '[Rollback 1] Released inventory reservation for ${data.orderId}');
        },
      ),
      // Step 2: Charge payment
      SagaStep(
        name: 'ChargePayment',
        action: (ctx, data) async {
          print('[Step 2] Charging credit card for ${data.orderId}');
          return CheckoutData(
            orderId: data.orderId,
            stockReserved: data.stockReserved,
            paymentCharged: true,
          );
        },
        compensate: (ctx, data) async {
          print('[Rollback 2] Refunded credit card for ${data.orderId}');
        },
      ),
      // Step 3: Schedule delivery (fails -> triggers Rollback 2 -> Rollback 1!)
      SagaStep(
        name: 'ScheduleDelivery',
        action: (ctx, data) async {
          throw StateError('Courier API offline');
        },
      ),
    ],
  );

  switch (result) {
    case SagaCompleted(:final data):
      print('Order completed! Tracking: ${data.trackingId}');
    case SagaCompensated(:final failedStep, :final error):
      print('Order rolled back because "$failedStep" failed: $error');
  }

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}
