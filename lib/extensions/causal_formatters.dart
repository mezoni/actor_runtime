import 'causal_tracer.dart';

/// Pure presentation formatting extension operating non-invasively on top of
/// [CausalTracer] to render recorded causal graphs as human-readable ASCII
/// trees for console diagnostics and test failure output.
extension CausalAsciiFormatter on CausalTracer {
  /// Renders all retained causal reaction trees (including any orphaned
  /// subtrees whose parent activator was evicted) as an indented ASCII
  /// hierarchy.
  ///
  /// When [includePayload] is `true`, appends each message's `toString()`
  /// payload representation alongside its runtime type and causal identifiers.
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

/// Pure presentation formatting extension operating non-invasively on top of
/// [CausalTracer] to export recorded Clinger `<T, M, A, P>` causal graphs as
/// Mermaid.js diagrams for documentation, issue reports, and visual debugging.
extension CausalMermaidFormatter on CausalTracer {
  /// Generates a Mermaid `flowchart TD` diagram visualizing causal message
  /// activation, receipt ordering, and child actor creation across all
  /// retained events:
  /// - **Solid arrows (`-->`):** Causal activation links connecting a parent
  ///   event (`activatorId`) to the outbound message events it triggered.
  /// - **Dotted arrows (`-.->`):** Causal actor-creation links (`created`)
  ///   connecting a spawning event (`creationEventId`) to the first event of
  ///   each spawned child actor, plus sequential receipt-order links
  ///   (`precursor`) within each actor's mailbox when [showPrecursorLinks] is
  ///   `true`.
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
