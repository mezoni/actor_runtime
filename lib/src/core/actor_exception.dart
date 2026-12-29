/// Base exception type for recoverable runtime and remote actor failures.
class ActorException implements Exception {
  final String message;

  const ActorException(this.message);

  @override
  String toString() {
    return 'ActorException: $message';
  }
}
