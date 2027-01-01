import 'dart:async';

import 'package:actor_runtime/actors.dart';

// 1. Message protocols.
sealed class AirlineMsg {}

final class CheckSeatsRequest extends AirlineMsg {
  final String correlationId;
  final String flightNumber;
  final ActorRef<OrderMsg> replyTo;

  CheckSeatsRequest({
    required this.correlationId,
    required this.flightNumber,
    required this.replyTo,
  });
}

sealed class OrderMsg {}

final class CreateOrder extends OrderMsg {
  final String orderId;
  final String flightNumber;

  CreateOrder({required this.orderId, required this.flightNumber});
}

final class SeatsAvailabilityReply extends OrderMsg {
  final String correlationId;
  final bool available;

  SeatsAvailabilityReply({
    required this.correlationId,
    required this.available,
  });
}

// 2. Functional behaviors.

Behavior<AirlineMsg> airlineBehavior(
  ActorContext<AirlineMsg> ctx,
  Map<String, int> seatsByFlight,
) {
  final logger = ctx.logger;
  return Behavior((msg) {
    switch (msg) {
      case CheckSeatsRequest(
          :final correlationId,
          :final flightNumber,
          :final replyTo,
        ):
        final seats = seatsByFlight[flightNumber] ?? 0;
        final available = seats > 0;
        logger.logInfo(
          'Airline',
          'Flight $flightNumber ($correlationId): seats=$seats -> available=$available',
        );

        ctx.send(
          replyTo,
          SeatsAvailabilityReply(
            correlationId: correlationId,
            available: available,
          ),
        );

        if (available) {
          final updatedSeats = Map<String, int>.of(seatsByFlight)
            ..[flightNumber] = seats - 1;
          return airlineBehavior(ctx, updatedSeats);
        }
        return Behavior.same();
    }
  });
}

/// Order service behavior tracking in-flight requests in an immutable map
/// keyed by `correlationId`.
Behavior<OrderMsg> orderServiceBehavior(
  ActorContext<OrderMsg> ctx, {
  required ActorRef<AirlineMsg> airline,
  Map<String, String> pendingOrders = const {},
}) {
  final logger = ctx.logger;
  return Behavior((msg) {
    switch (msg) {
      case CreateOrder(:final orderId, :final flightNumber):
        final correlationId = 'req-$orderId';
        logger.logInfo(
          'Orders',
          'Checking flight $flightNumber ($correlationId)...',
        );

        ctx.send(
          airline,
          CheckSeatsRequest(
            correlationId: correlationId,
            flightNumber: flightNumber,
            replyTo: ctx.self,
          ),
        );

        return orderServiceBehavior(
          ctx,
          airline: airline,
          pendingOrders: {...pendingOrders, correlationId: flightNumber},
        );

      case SeatsAvailabilityReply(:final correlationId, :final available):
        final flight = pendingOrders[correlationId];
        if (flight == null) {
          return Behavior.ignored();
        }

        final status = available ? 'CONFIRMED' : 'REJECTED (no seats)';
        logger.logInfo(
          'Orders',
          'Order $correlationId for $flight -> $status',
        );

        final updated = Map<String, String>.of(pendingOrders)
          ..remove(correlationId);
        return orderServiceBehavior(
          ctx,
          airline: airline,
          pendingOrders: updated,
        );
    }
  });
}

/// Demonstrates the Request-Reply pattern using `replyTo` and `correlationId`
/// between two functional actors.
Future<void> main() async {
  final system = ActorSystem();
  system.logger.listen(print);

  final airline = system.spawn<AirlineMsg>(
    'airline_service',
    (ctx) => airlineBehavior(ctx, {'SU-100': 1, 'SU-200': 0}),
  );

  final orders = system.spawn<OrderMsg>(
    'order_service',
    (ctx) => orderServiceBehavior(ctx, airline: airline),
  );

  system.send(orders, CreateOrder(orderId: 'abc-123', flightNumber: 'SU-100'));
  system.send(orders, CreateOrder(orderId: 'def-456', flightNumber: 'SU-100'));
  system.send(orders, CreateOrder(orderId: 'xyz-789', flightNumber: 'SU-200'));

  await Future<void>.delayed(const Duration(milliseconds: 200));
  system.terminateAll();
}
