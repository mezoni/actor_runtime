import '../actors.dart';

/// Serializer for converting objects of type [T] to and from a [Map].
///
/// Uses the string identifier [typeKey] to distinguish types during serialization.
/// The type [T] cannot be nullable (e.g., `String?`).
final class TypedSerializer<T> {
  /// Unique string key identifying the serialized type.
  final String typeKey;

  /// Function to convert an instance of [T] into a key-value map.
  final Map<String, Object?> Function(T value) toJson;

  /// Function to restore an instance of [T] from a key-value map.
  final T Function(Map<String, Object?> map) fromJson;

  /// Creates an instance of [TypedSerializer] for a non-nullable type [T].
  ///
  /// Throws an [ArgumentError] if a nullable type is passed as [T]
  /// (i.e., `null is T`).
  TypedSerializer({
    required this.typeKey,
    required this.toJson,
    required this.fromJson,
  }) {
    if (null is T) {
      throw ArgumentError(
        'Type argument T ($T) must be non-nullable.',
      );
    }
  }

  /// Returns the [Type] object corresponding to the type parameter [T].
  Type get type => T;

  /// Deserializes an object of type [T] from [map] using the [fromJson] function.
  T decode(Map<String, Object?> map) {
    return fromJson(map);
  }

  /// Serializes [value] into a [Map] using the [toJson] function.
  Map<String, Object?> encode(T value) {
    return toJson(value);
  }
}

/// Registry mapping runtime Dart types and string type keys to
/// [TypedSerializer] instances for polymorphic JSON-compatible map serialization.
///
/// Used across persistence journals and remote messaging nodes to encode typed
/// Dart messages, commands, events, and snapshots into self-describing,
/// JSON-compatible maps (tagged with [TypedSerializer.typeKey]) and reconstruct
/// the corresponding typed instances upon deserialization.
final class TypeRegistry {
  static const String _nullTypeKey = '#_null';

  final Map<Type, TypedSerializer<Object?>> _byType = {};

  final Map<String, TypedSerializer<Object?>> _byKey = {};

  /// Creates a [TypeRegistry] pre-populated with built-in serializers
  /// for `null`, Dart primitives (`bool`, `int`, `double`, `String`),
  /// `Duration`, `DateTime`, and `AskReply`.
  TypeRegistry() {
    _registerBuiltInSerializers();
  }

  /// Decodes a tagged JSON-compatible [map] envelope back into its
  /// strongly-typed Dart object.
  ///
  /// Reads the type discriminator from [map], looks up the matching
  /// [TypedSerializer] registered via [register], and invokes
  /// [TypedSerializer.decode] on the serialized payload.
  ///
  /// Throws a [FormatException] if the envelope structure is malformed, or a
  /// [StateError] when no serializer is registered for the envelope's type key.
  Object? decode(Map<String, Object?> map) {
    final typeKey = map['type'] as String?;
    if (typeKey == null) {
      throw FormatException('Missing "type" field in serialized map: $map');
    }

    if (typeKey == _nullTypeKey) {
      return null;
    }

    final serializer = _byKey[typeKey];
    if (serializer == null) {
      throw StateError(
        'No TypedSerializer registered for type key "$typeKey".',
      );
    }

    final payload = (map['payload'] as Map).cast<String, Object?>();
    return serializer.decode(payload);
  }

  /// Encodes [value] into a tagged JSON-compatible map envelope
  /// `{"type": ..., "payload": ...}`.
  ///
  /// Looks up the [TypedSerializer] registered for `value.runtimeType` via
  /// [register] and serializes [value] into the `"payload"` map alongside its
  /// string `"type"` discriminator.
  ///
  /// Throws a [StateError] if no serializer is registered for [value]'s runtime
  /// type.
  Map<String, Object?> encode(Object? value) {
    if (value == null) {
      return const {
        'type': _nullTypeKey,
        'payload': <String, Object?>{},
      };
    }

    final serializer = _byType[value.runtimeType];
    if (serializer == null) {
      throw StateError(
        'No TypedSerializer registered for runtime type ${value.runtimeType}.',
      );
    }

    return {
      'type': serializer.typeKey,
      'payload': serializer.encode(value),
    };
  }

  /// Registers a [TypedSerializer] for Dart type [T] and its discriminator
  /// [TypedSerializer.typeKey].
  ///
  /// Associates both the runtime type [T] (used during [encode]) and the
  /// string [TypedSerializer.typeKey] (used during [decode]) with [serializer]
  /// so values of type [T] can round-trip through JSON-compatible map envelopes.
  ///
  /// Throws an [ArgumentError] if a serializer is already registered for type
  /// [T] or if [TypedSerializer.typeKey] collides with an existing registration.
  void register<T>(TypedSerializer<T> serializer) {
    if (null is T) {
      throw ArgumentError(
        'Type argument T ($T) must be non-nullable. Register the non-nullable base type instead.',
      );
    }

    if (serializer.typeKey == _nullTypeKey) {
      throw ArgumentError(
        'Type key "$_nullTypeKey" is reserved by TypeRegistry.',
      );
    }

    if (_byType.containsKey(T)) {
      throw ArgumentError(
        'Type $T is already registered in TypeRegistry.',
      );
    }

    if (_byKey.containsKey(serializer.typeKey)) {
      throw ArgumentError(
        'Type key "${serializer.typeKey}" is already registered in TypeRegistry.',
      );
    }

    _byType[T] = serializer;
    _byKey[serializer.typeKey] = serializer;
  }

  void _registerBuiltInSerializers() {
    register<bool>(
      TypedSerializer<bool>(
        typeKey: '#_bool',
        toJson: (value) => {'value': value},
        fromJson: (map) => map['value'] as bool,
      ),
    );
    register<int>(
      TypedSerializer<int>(
        typeKey: '#_int',
        toJson: (value) => {'value': value},
        fromJson: (map) => map['value'] as int,
      ),
    );
    register<double>(
      TypedSerializer<double>(
        typeKey: '#_double',
        toJson: (value) => {'value': value},
        fromJson: (map) => (map['value'] as num).toDouble(),
      ),
    );
    register<String>(
      TypedSerializer<String>(
        typeKey: '#_String',
        toJson: (value) => {'value': value},
        fromJson: (map) => map['value'] as String,
      ),
    );
    register<Duration>(
      TypedSerializer<Duration>(
        typeKey: '#_Duration',
        toJson: (value) => {'value': value.inMicroseconds},
        fromJson: (map) => Duration(microseconds: map['value'] as int),
      ),
    );
    register<DateTime>(
      TypedSerializer<DateTime>(
        typeKey: '#_DateTime',
        toJson: (value) => {'value': value.toUtc().toIso8601String()},
        fromJson: (map) => DateTime.parse(map['value'] as String),
      ),
    );
    register<AskReplySuccess>(
      TypedSerializer<AskReplySuccess>(
        typeKey: '#_AskReplySuccess',
        toJson: (value) => {'value': encode(value.value)},
        fromJson: (map) => AskReplySuccess(
          decode((map['value'] as Map).cast<String, Object?>()),
        ),
      ),
    );
    register<AskReplyFailure>(
      TypedSerializer<AskReplyFailure>(
        typeKey: '#_AskFailure',
        toJson: (value) => {
          'error': value.error.toString(),
          'stackTrace': value.stackTrace.toString(),
        },
        fromJson: (map) {
          final errorText = map['error'] as String? ?? 'Remote ask failed';
          final traceText = map['stackTrace'] as String? ?? '';
          final trace = traceText.isEmpty
              ? StackTrace.empty
              : StackTrace.fromString(traceText);
          return AskReplyFailure(ActorException(errorText), trace);
        },
      ),
    );
  }
}
