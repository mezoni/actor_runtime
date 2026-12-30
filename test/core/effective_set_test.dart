import 'package:actor_runtime/src/core/_effective_set.dart';
import 'package:test/test.dart';

void main() {
  group('EffectiveSet', () {
    group('Initialization & Thresholds', () {
      test('starts empty', () {
        final set = EffectiveSet<int>();
        expect(set.isEmpty, isTrue);
        expect(set.length, 0);
        expect(set.contains(1), isFalse);
        expect(set.toList(), isEmpty);
      });

      test('throws AssertionError if smallThreshold < 1', () {
        expect(() => EffectiveSet<int>(smallThreshold: 0),
            throwsA(isA<ArgumentError>()));
        expect(() => EffectiveSet<int>(smallThreshold: -5),
            throwsA(isA<ArgumentError>()));
      });

      test('EffectiveSet.of creates populated set', () {
        final set = EffectiveSet<int>.of([1, 2, 2, 3]);
        expect(set.length, 3);
        expect(set.containsAll([1, 2, 3]), isTrue);
      });
    });

    group('Single Mode (0-1 elements)', () {
      test('adds, checks, and removes single element', () {
        final set = EffectiveSet<String>();

        expect(set.add('a'), isTrue);
        expect(set.length, 1);
        expect(set.contains('a'), isTrue);
        expect(set.contains('b'), isFalse);

        // Duplicate add returns false
        expect(set.add('a'), isFalse);
        expect(set.length, 1);

        // Remove non-existent returns false
        expect(set.remove('b'), isFalse);
        expect(set.length, 1);

        // Remove existing returns true
        expect(set.remove('a'), isTrue);
        expect(set.isEmpty, isTrue);
        expect(set.contains('a'), isFalse);
      });

      test('handles nullable elements properly in single mode', () {
        final set = EffectiveSet<String?>();
        expect(set.contains(null), isFalse);

        expect(set.add(null), isTrue);
        expect(set.length, 1);
        expect(set.contains(null), isTrue);
        expect(set.lookup(null), isNull);
        expect(set.toList(), [null]);

        // Duplicate null
        expect(set.add(null), isFalse);
        expect(set.length, 1);

        // Remove null
        expect(set.remove(null), isTrue);
        expect(set.isEmpty, isTrue);
        expect(set.contains(null), isFalse);
      });
    });

    group('Mode Escalation (single -> small -> normal)', () {
      test('escalates through all modes with default threshold (5)', () {
        final set = EffectiveSet<int>();

        // 1 element -> single
        expect(set.add(1), isTrue);
        expect(set.length, 1);

        // 2..5 elements -> small
        for (var i = 2; i <= 5; i++) {
          expect(set.add(i), isTrue);
          expect(set.add(i), isFalse); // duplicate check in small mode
          expect(set.length, i);
        }
        expect(set.containsAll([1, 2, 3, 4, 5]), isTrue);

        // 6th element -> normal
        expect(set.add(6), isTrue);
        expect(set.add(6), isFalse); // duplicate check in normal mode
        expect(set.length, 6);
        expect(set.containsAll([1, 2, 3, 4, 5, 6]), isTrue);
      });

      test('handles smallThreshold = 1 (direct upgrade single -> normal)', () {
        final set = EffectiveSet<int>(smallThreshold: 1);

        expect(set.add(10), isTrue);
        expect(set.length, 1);

        // Second element should bypass small mode and go straight to normal
        expect(set.add(20), isTrue);
        expect(set.length, 2);
        expect(set.contains(10), isTrue);
        expect(set.contains(20), isTrue);
        expect(set.add(20), isFalse);
      });
    });

    group('No Downgrade Behavior', () {
      test(
          'remains operational after removing elements from small and normal modes',
          () {
        final set = EffectiveSet<int>(smallThreshold: 3);

        // Escalate to small (2 elements)
        set.addAll([1, 2]);
        expect(set.remove(1), isTrue);
        expect(set.length, 1);
        expect(set.contains(2), isTrue);
        expect(set.add(3), isTrue);
        expect(set.length, 2);

        // Escalate to normal (4 elements)
        set.addAll([4, 5]);
        expect(set.length, 4);

        // Remove down to 1 element
        expect(set.remove(2), isTrue);
        expect(set.remove(3), isTrue);
        expect(set.remove(4), isTrue);
        expect(set.length, 1);
        expect(set.contains(5), isTrue);

        // Re-add elements
        expect(set.add(100), isTrue);
        expect(set.length, 2);
        expect(set.containsAll([5, 100]), isTrue);
      });

      test('clear() empties set while preserving functionality', () {
        final set = EffectiveSet<int>(smallThreshold: 2)..addAll([1, 2, 3]);
        expect(set.length, 3);

        set.clear();
        expect(set.isEmpty, isTrue);
        expect(set.length, 0);
        expect(set.contains(1), isFalse);

        // Add again after clear
        expect(set.add(42), isTrue);
        expect(set.length, 1);
        expect(set.contains(42), isTrue);
      });
    });

    group('Custom Iterators & SetBase methods', () {
      test('_EmptyIterator adheres to Iterator contract', () {
        final set = EffectiveSet<int>();
        final it = set.iterator;

        expect(() => it.current, throwsStateError);
        expect(it.moveNext(), isFalse);
        expect(() => it.current, throwsStateError);
      });

      test('_SingleValueIterator adheres to Iterator contract', () {
        final set = EffectiveSet<String>()..add('only');
        final it = set.iterator;

        // Before first moveNext()
        expect(() => it.current, throwsStateError);

        // At element
        expect(it.moveNext(), isTrue);
        expect(it.current, 'only');

        // After element
        expect(it.moveNext(), isFalse);
        expect(() => it.current, throwsStateError);
      });

      test('lookup returns exact identical instance', () {
        final obj1 = _Box(1, 'first');
        final obj2 = _Box(1, 'second'); // equal by id, different instance

        // Single mode
        final singleSet = EffectiveSet<_Box>()..add(obj1);
        expect(identical(singleSet.lookup(obj2), obj1), isTrue);
        expect(singleSet.lookup(_Box(2, 'other')), isNull);

        // Small mode
        final smallSet = EffectiveSet<_Box>()..addAll([obj1, _Box(2, 'two')]);
        expect(identical(smallSet.lookup(obj2), obj1), isTrue);

        // Normal mode
        final normalSet = EffectiveSet<_Box>(smallThreshold: 1)
          ..addAll([obj1, _Box(2, 'two')]);
        expect(identical(normalSet.lookup(obj2), obj1), isTrue);
      });

      test('standard SetBase operations work across all modes', () {
        final setA = EffectiveSet<int>(smallThreshold: 2)
          ..addAll([1, 2, 3]); // normal
        final setB = EffectiveSet<int>(smallThreshold: 5)
          ..addAll([3, 4]); // small

        expect(setA.union(setB), {1, 2, 3, 4});
        expect(setA.intersection(setB), {3});
        expect(setA.difference(setB), {1, 2});
        expect(setA.toSet(), {1, 2, 3});
      });
    });

    group('toList()', () {
      test('returns growable and fixed-length lists in single mode (empty)',
          () {
        final set = EffectiveSet<int>();

        final growable = set.toList();
        expect(growable, isEmpty);
        expect(() => growable.add(1), returnsNormally);

        final fixed = set.toList(growable: false);
        expect(fixed, isEmpty);
        expect(() => fixed.add(1), throwsUnsupportedError);
      });

      test('returns growable and fixed-length lists in single mode (1 element)',
          () {
        final set = EffectiveSet<int>()..add(42);

        final growable = set.toList();
        expect(growable, [42]);
        expect(() => growable.add(99), returnsNormally);
        expect(set.length, 1); // Mutating returned list does not affect set

        final fixed = set.toList(growable: false);
        expect(fixed, [42]);
        expect(() => fixed.add(99), throwsUnsupportedError);
      });

      test('returns growable and fixed-length lists in small mode', () {
        final set = EffectiveSet<int>(smallThreshold: 3)..addAll([1, 2]);

        final growable = set.toList();
        expect(growable, [1, 2]);
        expect(() => growable.add(3), returnsNormally);
        expect(set.length, 2); // Does not mutate internal _list

        final fixed = set.toList(growable: false);
        expect(fixed, [1, 2]);
        expect(() => fixed.add(3), throwsUnsupportedError);
      });

      test('returns growable and fixed-length lists in normal mode', () {
        final set = EffectiveSet<int>(smallThreshold: 2)..addAll([1, 2, 3]);

        final growable = set.toList();
        expect(growable, unorderedEquals([1, 2, 3]));
        expect(() => growable.add(4), returnsNormally);
        expect(set.length, 3); // Does not mutate internal _set

        final fixed = set.toList(growable: false);
        expect(fixed, unorderedEquals([1, 2, 3]));
        expect(() => fixed.add(4), throwsUnsupportedError);
      });
    });
  });
}

class _Box {
  final int id;
  final String label;

  _Box(this.id, this.label);

  @override
  bool operator ==(Object other) => other is _Box && other.id == id;

  @override
  int get hashCode => id.hashCode;
}
