import 'package:actor_runtime/actors.dart';

import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/causal_formatters.dart';
import 'package:actor_runtime/extensions/causal_tracer.dart';
import 'package:test/test.dart';

void main() {
  group('CausalTracer & Formatters', () {
    late ActorTestKit kit;
    late CausalTracer tracer;
    late ActorSystem tracedSystem;

    setUp(() {
      kit = ActorTestKit();
      tracer = CausalTracer();
      tracedSystem = ActorSystem(
        scheduler: kit.scheduler,
        onEvent: tracer.record,
      );
    });

    tearDown(() {
      tracedSystem.terminateAll();
      expect(tracedSystem.activeActorCount, 0);
    });

    test('1. Records events, builds causal chain, and tracks spawned actors',
        () {
      late ActorRef<String> childRef;

      final root = tracedSystem.spawn<String>('Root', (ctx) {
        return Behavior((msg) {
          if (msg == 'start') {
            childRef = ctx.spawn(
              'Worker',
              (cCtx) => Behavior((cMsg) {
                if (cMsg == 'work') {
                  cCtx.send(ctx.self, 'done');
                }
                return Behavior.stopped();
              }),
            );
            ctx.send(childRef, 'work');
          }
          return Behavior.same();
        });
      });

      tracedSystem.send(root, 'start');
      kit.flush();

      expect(tracer.length, 3);
      expect(tracer.rootEvents.map((e) => e.id), [1]);
      expect(tracer.spawnedBy(1), [childRef]);
      expect(tracer.forActor(root).map((e) => e.id), [1, 3]);

      // Chain from external trigger (evt#1) -> Worker (evt#2) -> Root reply (evt#3)
      final chain = tracer.causalChainTo(3);
      expect(chain.map((e) => e.id), [1, 2, 3]);

      final tree = tracer.buildTree(1)!;
      expect(tree.spawnedActors, [childRef]);
      expect(tree.children.single.event.id, 2);
      expect(tree.children.single.children.single.event.id, 3);
    });

    test('2. Filtering via where() and FIFO eviction via maxEvents', () {
      final boundedTracer = CausalTracer(maxEvents: 2);
      final sys = ActorSystem(
        scheduler: kit.scheduler,
        onEvent: boundedTracer.record,
      );

      final actor = sys.spawn<Object>(
        'Echo',
        (_) => Behavior((_) => Behavior.same()),
      );

      sys.send(actor, 'first');
      sys.send(actor, 42);
      sys.send(actor, 'third');
      kit.flush();

      // Only last 2 events retained
      expect(boundedTracer.length, 2);
      expect(boundedTracer.eventById(1), isNull);
      expect(boundedTracer.events.map((e) => e.id), [2, 3]);

      final onlyStrings = boundedTracer.where(
        target: actor,
        messageType: String,
      );
      expect(onlyStrings.map((e) => e.message), ['third']);

      sys.terminateAll();
    });

    test('3. External formatters produce ASCII tree and Mermaid diagram', () {
      final actor = tracedSystem.spawn<String>(
        'Greeter',
        (ctx) => Behavior((msg) {
          if (msg == 'hi') ctx.send(ctx.self, 'self_ack');
          return Behavior.same();
        }),
      );

      tracedSystem.send(actor, 'hi');
      kit.flush();

      final ascii = tracer.toAsciiTrees();
      expect(ascii, contains('[evt#1] Greeter<NIL, 0> : String [P: NIL]'));
      expect(
          ascii, contains('└─▶ [evt#2] Greeter<NIL, 0> : String [P: evt#1]'));

      final mermaid = tracer.toMermaidFlowchart();
      expect(mermaid, contains('EXT((External)) -->|activates| E1'));
      expect(mermaid, contains('E1 -->|activates| E2'));
      expect(mermaid, contains('E1 -.->|precursor| E2'));
    });

    test(
        '4. Preserves orphaned subtrees in buildAllTrees and marks evicted links in Mermaid',
        () {
      final boundedTracer = CausalTracer(maxEvents: 2);
      final sys = ActorSystem(
        scheduler: kit.scheduler,
        onEvent: boundedTracer.record,
      );

      late ActorRef<String> worker;
      final gateway = sys.spawn<String>(
        'Gateway',
        (ctx) => Behavior((msg) {
          if (msg == 'start') {
            ctx.send(worker, 'step1');
          }
          return Behavior.same();
        }),
      );

      worker = sys.spawn<String>(
        'Worker',
        (ctx) => Behavior((msg) {
          if (msg == 'step1') {
            ctx.send(gateway, 'step2');
          }
          return Behavior.same();
        }),
      );

      // Produces 3 causal events:
      // evt#1: Gateway ('start', activator: null) -> evicted
      // evt#2: Worker ('step1', activator: 1) -> retained (orphaned root)
      // evt#3: Gateway ('step2', activator: 2, precursor: 1) -> retained
      sys.send(gateway, 'start');
      kit.flush();

      expect(boundedTracer.events.map((e) => e.id), [2, 3]);
      expect(boundedTracer.rootEvents.map((e) => e.id), [2]);

      final trees = boundedTracer.buildAllTrees();
      expect(trees, hasLength(1));
      expect(trees.single.event.id, 2);
      expect(trees.single.children.single.event.id, 3);

      final mermaid = boundedTracer.toMermaidFlowchart();
      expect(mermaid, contains('EVICTED((Evicted)) -->|activates| E2'));
      expect(mermaid, contains('E2 -->|activates| E3'));
      expect(mermaid, isNot(contains('E1 -.->|precursor| E3')));

      sys.terminateAll();
    });
  });
}
