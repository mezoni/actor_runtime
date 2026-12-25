import 'dart:convert';
import 'dart:io';

import '../actors.dart';
import 'persistence.dart';

/// Registry mapping runtime Dart types and string type tags to [TypeSerializer]s.
class JsonCodecRegistry {
  final Map<Type, TypeSerializer<Object?>> _byType = {};

  final Map<String, TypeSerializer<Object?>> _byKey = {};

  /// Decodes a tagged JSON envelope back into its strongly-typed Dart object.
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

  /// Registers a [TypeSerializer] for type [T].
  ///
  /// Throws [ArgumentError] if [T] or [serializer.typeKey] is already registered.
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

/// Synchronous, append-only JSON Lines (`.jsonl`) file-backed [EventJournal].
class JsonFileEventJournal implements EventJournal {
  final Directory directory;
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

/// Serializer contract converting strongly-typed Dart objects to/from JSON maps.
final class TypeSerializer<T> {
  final String typeKey;
  final Map<String, dynamic> Function(T value) toJson;
  final T Function(Map<String, dynamic> json) fromJson;

  TypeSerializer({
    required this.typeKey,
    required this.toJson,
    required this.fromJson,
  });

  T decode(Map<String, Object?> json) {
    return fromJson(json);
  }

  Map<String, Object?> encode(Object? value) {
    return toJson(value as T);
  }
}
