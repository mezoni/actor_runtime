import 'dart:convert';
import 'dart:io';

import '../actors.dart';
import 'persistence.dart';
import 'type_registry.dart';

/// Synchronous, append-only JSON Lines (`.jsonl`) file-backed [EventJournal]
/// implementation for event-sourced actors.
///
/// Persists each persistence ID's event stream in its own `.jsonl` file under
/// [directory] (alongside its latest state snapshot file), encoding domain
/// events and snapshots via [registry] and appending one serialized JSON line
/// per event.
class JsonFileEventJournal implements EventJournal {
  /// Directory on disk where per-entity `.jsonl` event logs and snapshot
  /// files are stored.
  final Directory directory;

  /// Type registry used to convert outgoing domain events and snapshots into
  /// JSON-compatible maps, and restore persisted records during recovery replay.
  final TypeRegistry registry;

  /// Creates a [JsonFileEventJournal] storing files inside [directory] and
  /// encoding payloads with [registry].
  ///
  /// Automatically creates [directory] recursively on disk if it does not yet
  /// exist.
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
      final record = <String, Object?>{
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
        (jsonDecode(file.readAsStringSync()) as Map).cast<String, Object?>();
    final dataMap = (record['data'] as Map).cast<String, Object?>();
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

      final Map<String, Object?> record;
      try {
        record = (jsonDecode(line) as Map).cast<String, Object?>();
      } catch (e) {
        throw FormatException(
          'Corrupt JSONL record in ${file.path} at line ${i + 1}: $e',
        );
      }

      final seqNr = record['sequenceNr'] as int;
      if (seqNr < fromSequenceNr) {
        continue;
      }

      final dataMap = (record['data'] as Map).cast<String, Object?>();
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
    final record = <String, Object?>{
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
