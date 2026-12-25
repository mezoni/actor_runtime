import 'dart:convert';
import 'dart:io';

import '../actors.dart';
import 'persistence.dart';

/// Registry mapping runtime Dart types and string type discriminators to
/// [TypeSerializer] instances for polymorphic JSON serialization.
///
/// Used across persistence journals and remote messaging nodes to encode typed
/// Dart messages, commands, events, and snapshots into self-describing JSON
/// maps (tagged with their `typeKey`) and reconstruct the corresponding typed
/// instances upon deserialization.
class JsonCodecRegistry {
  final Map<Type, TypeSerializer<Object?>> _byType = {};

  final Map<String, TypeSerializer<Object?>> _byKey = {};

  /// Decodes a tagged JSON envelope back into its strongly-typed Dart object.
  ///
  /// Reads the type discriminator from [tagged], looks up the matching
  /// [TypeSerializer] registered via [register], and invokes its `fromJson`
  /// factory on the serialized payload.
  ///
  /// Throws a [StateError] or [ArgumentError] (or [FormatException] if the
  /// envelope structure is malformed) when no serializer is registered for the
  /// envelope's type tag.
  Object? decode(Map<String, dynamic> tagged) {
    final typeKey = tagged['type'] as String?;
    if (typeKey == null) {
      throw FormatException('Missing "type" field in serialized JSON: $tagged');
    }

    final serializer = _byKey[typeKey];
    if (serializer == null) {
      throw StateError(
        'No TypeSerializer registered for type tag "$typeKey".',
      );
    }

    final payload = (tagged['payload'] as Map).cast<String, dynamic>();
    return serializer.decode(payload);
  }

  /// Encodes [value] into a tagged JSON envelope `{"type": ..., "payload": ...}`.
  ///
  /// Looks up the [TypeSerializer] registered for `value.runtimeType` (or a
  /// matching registered supertype) via [register] and serializes [value] into
  /// the `"payload"` map alongside its string `"type"` discriminator.
  ///
  /// Throws a [StateError] if no serializer is registered for [value]'s runtime
  /// type.
  Map<String, dynamic> encode(Object? value) {
    if (value == null) {
      throw StateError('Cannot serialize null event or snapshot payload.');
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
    if (_byType.containsKey(T)) {
      throw ArgumentError(
          'Type $T is already registered in JsonCodecRegistry.');
    }

    if (_byKey.containsKey(serializer.typeKey)) {
      throw ArgumentError(
        'Type tag "${serializer.typeKey}" is already registered in JsonCodecRegistry.',
      );
    }

    _byType[T] = serializer;
    _byKey[serializer.typeKey] = serializer;
  }
}

/// Synchronous, append-only JSON Lines (`.jsonl`) file-backed [EventJournal]
/// implementation for event-sourced actors.
///
/// Persists each persistence ID's event stream in its own `.jsonl` file under
/// [directory], encoding domain events into self-describing JSON envelopes via
/// [registry] and appending one serialized JSON line per event.
class JsonFileEventJournal implements EventJournal {
  /// Directory on disk where per-entity `.jsonl` event log files are stored.
  final Directory directory;

  /// Codec registry used to serialize outgoing domain events and deserialize
  /// persisted event envelopes during recovery replay.
  final JsonCodecRegistry registry;

  JsonFileEventJournal({
    required this.directory,
    required this.registry,
  }) {
    if (!directory.existsSync()) {
      directory.createSync(recursive: true);
    }
  }

  @override
  void appendAll<E>(
    String persistenceId,
    List<PersistedEnvelope<E>> envelopes,
  ) {
    if (envelopes.isEmpty) {
      return;
    }

    final file = _eventsFile(persistenceId);
    final buffer = StringBuffer();
    for (var i = 0; i < envelopes.length; i++) {
      final env = envelopes[i];
      final causal = env.causalEvent;
      final record = <String, dynamic>{
        'persistenceId': env.persistenceId,
        'sequenceNr': env.sequenceNr,
        'timestampMicros': env.timestamp.inMicroseconds,
        'data': registry.encode(env.event),
        if (causal != null)
          'causal': {
            'id': causal.id,
            'target': causal.target.toString(),
            'messageType': causal.message.runtimeType.toString(),
            'activatorId': causal.activatorId,
            'precursorId': causal.precursorId,
          },
      };

      buffer.writeln(jsonEncode(record));
    }

    file.writeAsStringSync(
      buffer.toString(),
      mode: FileMode.append,
      flush: true,
    );
  }

  @override
  StateSnapshot<S>? loadLatestSnapshot<S>(String persistenceId) {
    final file = _snapshotFile(persistenceId);
    if (!file.existsSync()) {
      return null;
    }

    final record =
        (jsonDecode(file.readAsStringSync()) as Map).cast<String, dynamic>();
    final dataMap = (record['data'] as Map).cast<String, dynamic>();
    return StateSnapshot<S>(
      persistenceId: record['persistenceId'] as String,
      sequenceNr: record['sequenceNr'] as int,
      state: registry.decode(dataMap) as S,
      timestamp: Duration(microseconds: record['timestampMicros'] as int),
    );
  }

  @override
  List<PersistedEnvelope<E>> readEvents<E>(
    String persistenceId, {
    int fromSequenceNr = 1,
  }) {
    final file = _eventsFile(persistenceId);
    if (!file.existsSync()) {
      return const [];
    }

    final lines = file.readAsLinesSync();
    final result = <PersistedEnvelope<E>>[];
    for (var i = 0; i < lines.length; i++) {
      final line = lines[i];
      if (line.trim().isEmpty) {
        continue;
      }

      final Map<String, dynamic> record;
      try {
        record = (jsonDecode(line) as Map).cast<String, dynamic>();
      } catch (e) {
        throw FormatException(
          'Corrupt JSONL record in ${file.path} at line ${i + 1}: $e',
        );
      }

      final seqNr = record['sequenceNr'] as int;
      if (seqNr < fromSequenceNr) {
        continue;
      }

      final dataMap = (record['data'] as Map).cast<String, dynamic>();
      final decodedEvent = registry.decode(dataMap) as E;
      final timestamp =
          Duration(microseconds: record['timestampMicros'] as int);

      ActorEvent? restoredCausal;
      final causalMap = record['causal'];
      if (causalMap is Map) {
        restoredCausal = ActorEvent(
          id: causalMap['id'] as int,
          target: ActorRef<Object?>(causalMap['target'] as String),
          message: causalMap['messageType'],
          activatorId: causalMap['activatorId'] as int?,
          precursorId: causalMap['precursorId'] as int?,
        );
      }

      result.add(
        PersistedEnvelope<E>(
          persistenceId: record['persistenceId'] as String,
          sequenceNr: seqNr,
          event: decodedEvent,
          timestamp: timestamp,
          causalEvent: restoredCausal,
        ),
      );
    }

    return List.unmodifiable(result);
  }

  @override
  void saveSnapshot<S>(StateSnapshot<S> snapshot) {
    final targetFile = _snapshotFile(snapshot.persistenceId);
    final tempFile = File('${targetFile.path}.tmp');
    final record = <String, dynamic>{
      'persistenceId': snapshot.persistenceId,
      'sequenceNr': snapshot.sequenceNr,
      'timestampMicros': snapshot.timestamp.inMicroseconds,
      'data': registry.encode(snapshot.state),
    };

    tempFile.writeAsStringSync(jsonEncode(record), flush: true);
    tempFile.renameSync(targetFile.path);
  }

  File _eventsFile(String persistenceId) {
    return File(
        '${directory.path}/${_safeFileBase(persistenceId)}.events.jsonl');
  }

  String _safeFileBase(String persistenceId) {
    final sanitized = persistenceId.replaceAll(RegExp(r'[^a-zA-Z0-9._-]'), '_');
    final encoded =
        base64Url.encode(utf8.encode(persistenceId)).replaceAll('=', '');
    return '${sanitized}_$encoded';
  }

  File _snapshotFile(String persistenceId) {
    return File(
      '${directory.path}/${_safeFileBase(persistenceId)}.snapshot.json',
    );
  }
}

/// Standalone serializer contract converting strongly-typed Dart objects of
/// type [T] to and from JSON maps.
///
/// Pairs a unique [typeKey] discriminator with bidirectional [toJson] and
/// [fromJson] conversion callbacks so typed values can be serialized across
/// persistence journals, network transports, or codec registries (such as
/// [JsonCodecRegistry]).
final class TypeSerializer<T> {
  /// Unique string discriminator identifying type [T] in serialized JSON
  /// envelopes (for example, `'Greet'` or `'OrderCreated'`).
  final String typeKey;

  /// Converts a strongly-typed instance [value] of type [T] into a JSON-safe
  /// field map.
  final Map<String, dynamic> Function(T value) toJson;

  /// Reconstructs an instance of type [T] from its serialized JSON field map.
  final T Function(Map<String, dynamic> json) fromJson;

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
