import 'dart:async';

import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/causal_formatters.dart';
import 'package:actor_runtime/extensions/causal_tracer.dart';

Future<void> main() async {
  final tracer = CausalTracer(maxEvents: 100);
  final system = ActorSystem(
    onEvent: tracer.record,
  );

  system.logger.listen(print);

  final checkout = system.spawn<CheckoutMsg>(
    'checkout',
    _checkoutCoordinator,
  );

  // Trigger an external root event (activatorId == null).
  system.send(checkout, PlaceOrder('ORD-77', 150));

  await Future<void>.delayed(const Duration(milliseconds: 200));

  // 1. Render hierarchical ASCII tree with spawned child actors and payloads.
  print('\n--- ASCII Causal Tree ---');
  print(tracer.toAsciiTrees(includePayload: true));

  // 2. Backtrack causal ancestor chain for a specific downstream message type.
  final approvals = tracer.where(messageType: PaymentApproved);
  if (approvals.isNotEmpty) {
    final chain = tracer.causalChainTo(approvals.first.id);
    print('\n--- Causal Chain to ${approvals.first.message.runtimeType} ---');
    print(
      chain
          .map((e) => 'evt#${e.id}(${e.target.name}: ${e.message})')
          .join(' -> '),
    );
  }

  // 3. Export Mermaid.js diagram showing activation (A) and precursor (P) links.
  print('\n--- Mermaid Flowchart ---');
  print(tracer.toMermaidFlowchart());
  print('');

  await Future<void>.delayed(Duration(milliseconds: 200));
  system.terminateAll();
}

// ---------------------------------------------------------------------------
// Domain messages.
// ---------------------------------------------------------------------------

sealed class CheckoutMsg {}

final class PlaceOrder extends CheckoutMsg {
  final String orderId;
  final int amount;
  PlaceOrder(this.orderId, this.amount);

  @override
  String toString() => 'PlaceOrder($orderId, \$$amount)';
}

final class PaymentApproved extends CheckoutMsg {
  final String orderId;
  PaymentApproved(this.orderId);

  @override
  String toString() => 'PaymentApproved($orderId)';
}

final class InventoryReserved extends CheckoutMsg {
  final String orderId;
  InventoryReserved(this.orderId);

  @override
  String toString() => 'InventoryReserved($orderId)';
}

// ---------------------------------------------------------------------------
// Actors participating in the causal workflow.
// ---------------------------------------------------------------------------

Behavior<CheckoutMsg> _checkoutCoordinator(ActorContext<CheckoutMsg> ctx) {
  var paid = false;
  var reserved = false;

  return Behavior((msg) {
    final system = ctx.system;
    final logger = system.logger;
    switch (msg) {
      case PlaceOrder(:final orderId, :final amount):
        // Spawn ephemeral child workers during this event (tracked via creationEventId).
        final paymentWorker = ctx.spawn<int>('payment_worker', (wCtx) {
          return Behavior((amt) {
            wCtx.send(ctx.self, PaymentApproved(orderId));
            return Behavior.stopped();
          });
        });

        final inventoryWorker = ctx.spawn<String>('inventory_worker', (wCtx) {
          return Behavior((id) {
            wCtx.send(ctx.self, InventoryReserved(id));
            return Behavior.stopped();
          });
        });

        ctx.send(paymentWorker, amount);
        ctx.send(inventoryWorker, orderId);
        return Behavior.same();

      case PaymentApproved(:final orderId):
        paid = true;
        if (paid && reserved) {
          logger.logInfo('Checkout', 'Order $orderId completed.');
        }
        return Behavior.same();

      case InventoryReserved(:final orderId):
        reserved = true;
        if (paid && reserved) {
          logger.logInfo('Checkout', 'Order $orderId completed.');
        }
        return Behavior.same();
    }
  });
}
