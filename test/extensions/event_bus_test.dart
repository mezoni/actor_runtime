import 'package:actor_runtime/actors.dart';
import 'package:actor_runtime/extensions/actor_test_kit.dart';
import 'package:actor_runtime/extensions/event_bus.dart';
import 'package:test/test.dart';

sealed class _BaseEvt {}

final class _OrderEvt extends _BaseEvt {
  final String id;
  _OrderEvt(this.id);
}

final class _UserEvt extends _BaseEvt {
  final String name;
  _UserEvt(this.name);
}

void main() {
  group('ActorEventBus (Pub-Sub)', () {
    late ActorTestKit kit;
    late ActorEventBus bus;

    setUp(() {
      kit = ActorTestKit();
      bus = ActorEventBus.spawn(kit.system);
    });

    tearDown(() {
      kit.disposeAndVerify();
    });

    test('1. Routes events by exact type, subtype hierarchy, and topic', () {
      final orderProbe = kit.createProbe<_OrderEvt>('OrderSub');
      final allEventsProbe = kit.createProbe<_BaseEvt>('AllSub');
      final topicProbe = kit.createProbe<String>('TopicSub');

      bus.subscribe<_OrderEvt>(orderProbe.ref);
      bus.subscribe<_BaseEvt>(allEventsProbe.ref, matchSubtypes: true);
      bus.subscribeTopic<String>('alerts', topicProbe.ref);
      kit.flush();

      final e1 = _OrderEvt('A1');
      final e2 = _UserEvt('Bob');

      bus.publish(e1);
      bus.publish(e2);
      bus.publish('Server CPU 95%', topic: 'alerts');
      kit.flush();

      expect(orderProbe.expectMessage<_OrderEvt>(), same(e1));
      orderProbe.expectNoMessage();

      expect(allEventsProbe.expectMessage<_BaseEvt>(), same(e1));
      expect(allEventsProbe.expectMessage<_BaseEvt>(), same(e2));

      expect(topicProbe.expectMessage<String>(), 'Server CPU 95%');
    });

    test('2. Automatically removes terminated subscribers without DeadLetters',
        () {
      final tempProbe = kit.createProbe<String>('TempSub');
      final activeProbe = kit.createProbe<String>('ActiveSub');

      bus.subscribe<String>(tempProbe.ref);
      bus.subscribe<String>(activeProbe.ref);
      kit.flush();

      kit.system.stop(tempProbe.ref);
      kit.flush();
      kit.logs.clear();

      bus.publish('hello');
      kit.flush();

      expect(activeProbe.expectMessage<String>(), 'hello');
      expect(kit.logs.where((l) => l.contains('[DeadLetter]')), isEmpty);
    });

    test('3. Exact type subscription (matchSubtypes: false) ignores subtypes',
        () {
      final exactBaseProbe = kit.createProbe<_BaseEvt>('ExactBaseSub');

      bus.subscribe<_BaseEvt>(exactBaseProbe.ref, matchSubtypes: false);
      kit.flush();

      bus.publish(_OrderEvt('A1'));
      kit.flush();
      exactBaseProbe.expectNoMessage();

      bus.subscribe<_BaseEvt>(exactBaseProbe.ref, matchSubtypes: true);
      kit.flush();

      final e2 = _OrderEvt('A2');
      bus.publish(e2);
      kit.flush();
      expect(exactBaseProbe.expectMessage<_BaseEvt>(), same(e2));
    });

    test('4. Topic subscriptions filter events by generic payload type E', () {
      final strProbe = kit.createProbe<String>('StrTopicSub');
      final intProbe = kit.createProbe<int>('IntTopicSub');

      bus.subscribeTopic<String>('mixed', strProbe.ref);
      bus.subscribeTopic<int>('mixed', intProbe.ref);
      kit.flush();

      bus.publish('hello', topic: 'mixed');
      bus.publish(42, topic: 'mixed');
      kit.flush();

      expect(strProbe.expectMessage<String>(), 'hello');
      strProbe.expectNoMessage();

      expect(intProbe.expectMessage<int>(), 42);
      intProbe.expectNoMessage();
    });

    test(
        '5. Unsubscribing removes specific or all subscriptions and re-arms watch',
        () {
      final subProbe = kit.createProbe<String>('Sub');

      bus.subscribe<String>(subProbe.ref);
      bus.subscribeTopic<String>('t1', subProbe.ref);
      bus.subscribeTopic<String>('t2', subProbe.ref);
      kit.flush();

      bus.unsubscribe(subProbe.ref, topic: 't1');
      kit.flush();

      bus.publish('msg1', topic: 't1');
      kit.flush();
      expect(subProbe.expectMessage<String>(), 'msg1');
      subProbe.expectNoMessage();

      bus.unsubscribe(subProbe.ref);
      kit.flush();

      bus.publish('msg2', topic: 't2');
      kit.flush();
      subProbe.expectNoMessage();

      bus.subscribe<String>(subProbe.ref);
      kit.flush();
      kit.system.stop(subProbe.ref);
      kit.flush();
      kit.logs.clear();

      bus.publish('msg3');
      kit.flush();
      expect(kit.logs.where((l) => l.contains('[DeadLetter]')), isEmpty);
    });

    test(
        '6. Multiple matching subscriptions on the same actor deliver independently',
        () {
      final dualProbe = kit.createProbe<_BaseEvt>('DualSub');

      bus.subscribe<_BaseEvt>(dualProbe.ref, matchSubtypes: true);
      bus.subscribe<_OrderEvt>(dualProbe.ref.castTo());
      kit.flush();

      final order = _OrderEvt('O1');
      bus.publish(order);
      kit.flush();

      expect(dualProbe.expectMessage<_BaseEvt>(), same(order));
      expect(dualProbe.expectMessage<_BaseEvt>(), same(order));
      dualProbe.expectNoMessage();
    });

    test('7. Before: subscribing an already dead actor cleans up immediately',
        () {
      final deadProbe = kit.createProbe<String>('DeadSub');
      kit.system.stop(deadProbe.ref);
      kit.flush();
      kit.logs.clear();

      bus.subscribe<String>(deadProbe.ref);
      bus.subscribeTopic<String>('news', deadProbe.ref);
      kit.flush();

      bus.publish('hello', topic: 'news');
      kit.flush();

      expect(kit.logs.where((l) => l.contains('[DeadLetter]')), isEmpty);
    });

    test('8. During: subscriber unsubscribing itself while handling an event',
        () {
      final received = <String>[];

      final selfUnsubscribingActor = kit.system.spawn<String>(
        'SelfUnsub',
        (ctx) => Behavior((msg) {
          received.add(msg);
          bus.unsubscribe(ctx.self);
          return Behavior.same();
        }),
      );

      bus.subscribe<String>(selfUnsubscribingActor);
      kit.flush();

      bus.publish('first');
      kit.flush();
      bus.publish('second');
      kit.flush();

      expect(received, ['first']);
    });

    test('9. After: redundant unsubscribe calls are safe and idempotent', () {
      final strangerProbe = kit.createProbe<String>('Stranger');

      expect(
        () {
          bus.unsubscribe(strangerProbe.ref);
          bus.unsubscribe(strangerProbe.ref, topic: 'non_existent');
          kit.flush();
        },
        returnsNormally,
      );
    });
  });
}
