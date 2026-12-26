import 'dart:isolate';
import 'worker_adapters.dart';

final class IsolateBootstrapPacket<Init> {
  final SendPort hostHandshakePort;
  final IsolatedEntryPoint<Init> entryPoint;
  final Init init;

  const IsolateBootstrapPacket({
    required this.hostHandshakePort,
    required this.entryPoint,
    required this.init,
  });
}
