import '../actors.dart';

/// Registry mapping runtime Dart types and string type discriminators to
/// [TypeSerializer] instances for polymorphic JSON serialization.
///
/// Used across persistence journals and remote messaging nodes to encode typed
/// Dart messages, commands, events, and snapshots into self-describing JSON
/// maps (tagged with their `typeKey`) and reconstruct the corresponding typed
/// instances upon deserialization.
class JsonCodecRegistry {
  static const String _nullTypeKey = '#_null';

  final Map<Type, TypeSerializer<Object?>> _byType = {};
  final Map<String, TypeSerializer<Object?>> _byKey = {};

  /// Creates a [JsonCodecRegistry] pre-populated with built-in serializers
  /// for `null`, Dart primitives (`bool`, `int`, `double`, `String`),
  /// `Duration`, `DateTime`, and `AskReply`.
  JsonCodecRegistry() {
    _registerBuiltInSerializers();
  }

  /// Decodes a tagged JSON envelope back into its strongly-typed Dart object.
  ///
  /// Reads the type discriminator from [tagged], looks up the matching
  /// [TypeSerializer] registered via [register], and invokes its `fromJson`
  /// factory on the serialized payload.
  ///
  /// Throws a [FormatException] if the envelope structure is malformed, or a
  /// [StateError] when no serializer is registered for the envelope's type tag.
  Object? decode(Map<String, Object?> tagged) {
    final typeKey = tagged['type'] as String?;
    if (typeKey == null) {
      throw FormatException('Missing "type" field in serialized JSON: $tagged');
    }

    if (typeKey == _nullTypeKey) {
      return null;
    }

    final serializer = _byKey[typeKey];
    if (serializer == null) {
      throw StateError(
        'No TypeSerializer registered for type tag "$typeKey".',
      );
    }

    final payload = (tagged['payload'] as Map).cast<String, Object?>();
    return serializer.decode(payload);
  }

  /// Encodes [value] into a tagged JSON envelope `{"type": ..., "payload": ...}`.
  ///
  /// Looks up the [TypeSerializer] registered for `value.runtimeType` via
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
        'No TypeSerializer registered for runtime type ${value.runtimeType}.',
      );
    }

    return {
      'type': serializer.typeKey,
      'payload': serializer.encode(value),
    };
  }

  /// Registers a [TypeSerializer] for Dart type [T] and its discriminator
  /// `serializer.typeKey`.
  ///
  /// Associates both the runtime type [T] (used during [encode]) and the
  /// string `serializer.typeKey` (used during [decode]) with [serializer] so
  /// values of type [T] can round-trip through JSON envelopes.
  ///
  /// Throws an [ArgumentError] if a serializer is already registered for type
  /// [T] or if `serializer.typeKey` collides with an existing registration.
  void register<T>(TypeSerializer<T> serializer) {
    if (null is T) {
      throw ArgumentError(
        'Cannot register nullable type $T in JsonCodecRegistry. Register the non-nullable base type instead.',
      );
    }

    if (serializer.typeKey == _nullTypeKey) {
      throw ArgumentError(
        'Type tag "$_nullTypeKey" is reserved by JsonCodecRegistry.',
      );
    }

    if (_byType.containsKey(T)) {
      throw ArgumentError(
        'Type $T is already registered in JsonCodecRegistry.',
      );
    }

    if (_byKey.containsKey(serializer.typeKey)) {
      throw ArgumentError(
        'Type tag "${serializer.typeKey}" is already registered in JsonCodecRegistry.',
      );
    }

    _byType[T] = serializer;
    _byKey[serializer.typeKey] = serializer;
  }

  void _registerBuiltInSerializers() {
    register<bool>(
      TypeSerializer<bool>(
        typeKey: '#_bool',
        toJson: (v) => {'value': v},
        fromJson: (json) => json['value'] as bool,
      ),
    );
    register<int>(
      TypeSerializer<int>(
        typeKey: '#_int',
        toJson: (v) => {'value': v},
        fromJson: (json) => json['value'] as int,
      ),
    );
    register<double>(
      TypeSerializer<double>(
        typeKey: '#_double',
        toJson: (v) => {'value': v},
        fromJson: (json) => (json['value'] as num).toDouble(),
      ),
    );
    register<String>(
      TypeSerializer<String>(
        typeKey: '#_String',
        toJson: (v) => {'value': v},
        fromJson: (json) => json['value'] as String,
      ),
    );
    register<Duration>(
      TypeSerializer<Duration>(
        typeKey: '#_Duration',
        toJson: (v) => {'value': v.inMicroseconds},
        fromJson: (json) => Duration(microseconds: json['value'] as int),
      ),
    );
    register<DateTime>(
      TypeSerializer<DateTime>(
        typeKey: '#_DateTime',
        toJson: (v) => {'value': v.toUtc().toIso8601String()},
        fromJson: (json) => DateTime.parse(json['value'] as String),
      ),
    );
    register<AskReplySuccess>(
      TypeSerializer<AskReplySuccess>(
        typeKey: '#_AskSuccess',
        toJson: (v) => {'value': encode(v.value)},
        fromJson: (json) => AskReplySuccess(
          decode((json['value'] as Map).cast<String, Object?>()),
        ),
      ),
    );
    register<AskReplyFailure>(
      TypeSerializer<AskReplyFailure>(
        typeKey: '#_AskFailure',
        toJson: (v) => {
          'error': v.error.toString(),
          'stackTrace': v.stackTrace.toString(),
        },
        fromJson: (json) {
          final errorText = json['error'] as String? ?? 'Remote ask failed';
          final traceText = json['stackTrace'] as String? ?? '';
          final trace = traceText.isEmpty
              ? StackTrace.empty
              : StackTrace.fromString(traceText);
          return AskReplyFailure(ActorException(errorText), trace);
        },
      ),
    );
  }
}

/// Standalone serializer contract converting strongly-typed Dart objects of
/// type [T] to and from JSON maps.
///
/// Associates a unique [typeKey] discriminator with bidirectional [toJson] and
/// [fromJson] conversion callbacks so typed values can be serialized across
/// persistence journals, network transports, or codec registries (such as
/// [JsonCodecRegistry]).
final class TypeSerializer<T> {
  /// Unique string discriminator identifying type [T] in serialized JSON
  /// envelopes (for example, `'Greet'` or `'OrderCreated'`).
  final String typeKey;

  /// Converts a strongly-typed instance of type [T] into a JSON-safe field
  /// map.
  final Map<String, Object?> Function(T value) toJson;

  /// Reconstructs an instance of type [T] from its serialized JSON field map.
  final T Function(Map<String, Object?> json) fromJson;

  /// Creates a [TypeSerializer] associating [typeKey] with bidirectional
  /// [toJson] and [fromJson] conversion callbacks for type [T].
  TypeSerializer({
    required this.typeKey,
    required this.toJson,
    required this.fromJson,
  });

  /// Deserializes [json] into an instance of type [T] by invoking [fromJson].
  T decode(Map<String, Object?> json) {
    return fromJson(json);
  }

  /// Serializes [value] into a JSON field map by casting [value] to [T] and
  /// invoking [toJson].
  ///
  /// Throws a [TypeError] if [value] is not an instance of [T].
  Map<String, Object?> encode(Object? value) {
    return toJson(value as T);
  }
}
