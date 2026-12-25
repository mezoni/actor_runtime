import 'causal_tracer.dart';

/// Pure presentation converters operating strictly on top of [CausalTracer].
extension CausalAsciiFormatter on CausalTracer {
  /// Renders all causal reaction trees as an indented ASCII hierarchy.
  String toAsciiTrees({bool includePayload = false}) {
    final trees = buildAllTrees();
    if (trees.isEmpty) {
      return '(no events recorded)';
    }

    final buffer = StringBuffer();
    for (var i = 0; i < trees.length; i++) {
      if (i > 0) {
        buffer.writeln();
      }

      _writeNode(buffer, trees[i], '', true, true, includePayload);
    }

    return buffer.toString().trimRight();
  }

  void _writeNode(
    StringBuffer buffer,
    CausalNode node,
    String prefix,
    bool isLast,
    bool isRoot,
    bool includePayload,
  ) {
    final e = node.event;
    final connector = isRoot ? '' : (isLast ? '└─▶ ' : '├─▶ ');
    final precursor =
        e.precursorId != null ? 'P: evt#${e.precursorId}' : 'P: NIL';
    final payload = includePayload ? ' (${e.message})' : '';
    buffer.writeln(
      '$prefix$connector[evt#${e.id}] ${e.target} : ${e.message.runtimeType}$payload [$precursor]',
    );

    final childPrefix = isRoot ? '' : '$prefix${isLast ? '    ' : '│   '}';
    final totalItems = node.spawnedActors.length + node.children.length;
    var index = 0;
    final spawnedActors = node.spawnedActors;
    for (var i = 0; i < spawnedActors.length; i++) {
      final spawned = spawnedActors[i];
      index++;
      final lastItem = index == totalItems;
      final branch = lastItem ? '└─* ' : '├─* ';
      buffer.writeln('$childPrefix$branch(spawned) $spawned');
    }

    final children = node.children;
    for (var j = 0; j < children.length; j++) {
      final child = children[j];
      index++;
      final lastItem = index == totalItems;
      _writeNode(buffer, child, childPrefix, lastItem, false, includePayload);
    }
  }
}

/// Exports recorded causal `<T, M, A, P>` relationships as a Mermaid.js flowchart.
extension CausalMermaidFormatter on CausalTracer {
  /// Generates a Mermaid `flowchart TD` diagram showing:
  /// - Solid arrows (`-->`): causal activation (`activatorId`)
  /// - Dotted arrows (`-.->`): receipt ordering (`precursor`) or actor creation (`created`)
  String toMermaidFlowchart({bool showPrecursorLinks = true}) {
    final all = events;
    if (all.isEmpty) {
      return 'flowchart TD\n  empty["No events recorded"]';
    }

    final buffer = StringBuffer('flowchart TD\n');
    for (var i = 0; i < all.length; i++) {
      final e = all[i];
      final safeTarget = e.target.toString().replaceAll('"', '&quot;');
      final label = 'evt#${e.id}: $safeTarget\\n${e.message.runtimeType}';
      buffer.writeln('  E${e.id}["$label"]');

      final activatorId = e.activatorId;
      if (activatorId == null) {
        buffer.writeln('  EXT((External)) -->|activates| E${e.id}');
      } else if (eventById(activatorId) != null) {
        buffer.writeln('  E$activatorId -->|activates| E${e.id}');
      } else {
        buffer.writeln('  EVICTED((Evicted)) -->|activates| E${e.id}');
      }

      final precursorId = e.precursorId;
      if (showPrecursorLinks &&
          precursorId != null &&
          eventById(precursorId) != null) {
        final linkLabel =
            precursorId == e.target.creationEventId ? 'created' : 'precursor';
        buffer.writeln('  E$precursorId -.->|$linkLabel| E${e.id}');
      }
    }

    return buffer.toString().trimRight();
  }
}
