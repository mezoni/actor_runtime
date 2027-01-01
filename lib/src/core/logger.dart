/// A lightweight synchronous logger with listener subscriptions.
final class Logger {
  /// Optional time provider. Can be assigned after initialization.
  Duration Function()? now;

  final List<void Function(LogRecord record)> _listeners = [];

  Logger({this.now});

  /// Subscribes a [listener] to receive all emitted [LogRecord] events.
  ///
  /// Returns a callback that removes the subscription when invoked.
  void Function() listen(void Function(LogRecord record) listener) {
    _listeners.add(listener);
    return () {
      _listeners.remove(listener);
    };
  }

  /// Emits a new [LogRecord] synchronously to all active listeners.
  void log(
    LogLevel level,
    String source,
    String message, {
    String? tag,
    Object? error,
    StackTrace? stackTrace,
  }) {
    if (_listeners.isEmpty) {
      return;
    }

    final record = LogRecord(
      level: level,
      source: source,
      message: message,
      tag: tag,
      now: now?.call(),
      error: error,
      stackTrace: stackTrace,
    );

    for (var i = 0; i < _listeners.length; i++) {
      _listeners[i](record);
    }
  }

  /// Logs a message at [LogLevel.debug].
  void logDebug(
    String source,
    String message, {
    String? tag,
  }) {
    log(LogLevel.debug, source, message, tag: tag);
  }

  /// Logs a message at [LogLevel.error].
  void logError(
    String source,
    String message, {
    String? tag,
    Object? error,
    StackTrace? stackTrace,
  }) {
    log(
      LogLevel.error,
      source,
      message,
      tag: tag,
      error: error,
      stackTrace: stackTrace,
    );
  }

  /// Logs a message at [LogLevel.info].
  void logInfo(
    String source,
    String message, {
    String? tag,
  }) {
    log(LogLevel.info, source, message, tag: tag);
  }

  /// Logs a message at [LogLevel.warning].
  void logWarning(
    String source,
    String message, {
    String? tag,
    Object? error,
    StackTrace? stackTrace,
  }) {
    log(
      LogLevel.warning,
      source,
      message,
      tag: tag,
      error: error,
      stackTrace: stackTrace,
    );
  }
}

/// Severity level of a log entry.
enum LogLevel {
  /// Fine-grained diagnostic information.
  debug,

  /// General operational events.
  info,

  /// Unexpected situations that do not stop execution.
  warning,

  /// Failures and critical errors.
  error,
}

/// Immutable representation of a single log event.
final class LogRecord {
  /// The severity level of this record.
  final LogLevel level;

  /// The name or identifier of the component that emitted the log.
  final String source;

  /// Optional sub-category or error tag (e.g. 'PipeError').
  final String? tag;

  /// The log message payload.
  final String message;

  /// Optional error object associated with this log event.
  final Object? error;

  /// Optional stack trace associated with this log event.
  final StackTrace? stackTrace;

  /// Optional timestamp when this record was created.
  final Duration? now;

  /// Creates a new [LogRecord].
  const LogRecord({
    required this.level,
    required this.source,
    required this.message,
    this.tag,
    this.error,
    this.stackTrace,
    this.now,
  });

  @override
  String toString() {
    final time = now != null ? '$now ' : '';
    final tagPart = tag != null ? '[$tag]' : '';
    return '$time[$source]$tagPart $message';
  }
}
