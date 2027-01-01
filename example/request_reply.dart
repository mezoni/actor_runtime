import 'dart:async';

import 'package:actor_runtime/actors.dart';

// 1. Message protocols.

sealed class AirlineMsg {}

final class CheckSeatsRequest extends AirlineMsg
    implements Ask<AirlineMsg, SeatsAvailabilityReply> {
  final String flightNumber;

  CheckSeatsRequest({required this.flightNumber});
}

final class SeatsAvailabilityReply {
  final bool available;

  const SeatsAvailabilityReply({required this.available});
}

sealed class OrderMsg {}

final class CreateOrder extends OrderMsg {
  final String orderId;
  final String flightNumber;

  CreateOrder({required this.orderId, required this.flightNumber});
}

final class _OrderChecked extends OrderMsg {
  final String orderId;
  final String flightNumber;
  final bool available;

  _OrderChecked({
    required this.orderId,
    required this.flightNumber,
    required this.available,
  });
}

final class _OrderCheckFailed extends OrderMsg {
  final String orderId;
  final String flightNumber;
  final Object error;

  _OrderCheckFailed({
    required this.orderId,
    required this.flightNumber,
    required this.error,
  });
}

// 2. Functional behaviors.

Behavior<AirlineMsg> airlineBehavior(
  ActorContext<AirlineMsg> ctx,
  Map<String, int> seatsByFlight,
) {
  final logger = ctx.logger;
  return Behavior((msg) {
    final env = ctx.envelope;
    switch (msg) {
      case CheckSeatsRequest(:final flightNumber):
        final seats = seatsByFlight[flightNumber] ?? 0;
        final available = seats > 0;
        logger.logInfo(
          'Airline',
          'Flight $flightNumber: seats=$seats -> available=$available',
        );

        env.reply(msg, SeatsAvailabilityReply(available: available));

        if (available) {
          final updatedSeats = Map<String, int>.of(seatsByFlight)
            ..[flightNumber] = seats - 1;
          return airlineBehavior(ctx, updatedSeats);
        }
        return Behavior.same();
    }
  });
}

/// Order service behavior delegating seat checks via `ctx.ask` without
/// manual `correlationId` or in-flight tracking maps.
Behavior<OrderMsg> orderServiceBehavior(
  ActorContext<OrderMsg> ctx, {
  required ActorRef<AirlineMsg> airline,
}) {
  final logger = ctx.logger;
  return Behavior((msg) {
    switch (msg) {
      case CreateOrder(:final orderId, :final flightNumber):
        logger.logInfo(
          'Orders',
          'Checking flight $flightNumber for $orderId...',
        );

        ctx.ask(
          airline,
          CheckSeatsRequest(flightNumber: flightNumber),
          timeout: const Duration(seconds: 2),
          onDone: (reply) => ctx.send(
            ctx.self,
            _OrderChecked(
              orderId: orderId,
              flightNumber: flightNumber,
              available: reply.available,
            ),
          ),
          onError: (error, _) => ctx.send(
            ctx.self,
            _OrderCheckFailed(
              orderId: orderId,
              flightNumber: flightNumber,
              error: error,
            ),
          ),
        );
        return Behavior.same();

      case _OrderChecked(:final orderId, :final flightNumber, :final available):
        final status = available ? 'CONFIRMED' : 'REJECTED (no seats)';
        logger.logInfo(
          'Orders',
          'Order $orderId for $flightNumber -> $status',
        );
        return Behavior.same();

      case _OrderCheckFailed(:final orderId, :final flightNumber, :final error):
        logger.logInfo(
          'Orders',
          'Order $orderId for $flightNumber -> FAILED ($error)',
        );
        return Behavior.same();
    }
  });
}

/// Demonstrates the Request-Reply pattern using [MessageEnvelope] and
/// [ActorContext.ask] between two functional actors.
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

  await Future<void>.delayed(const Duration(milliseconds: 500));
  system.terminateAll();
}
