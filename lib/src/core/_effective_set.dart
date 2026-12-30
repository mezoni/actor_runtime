import 'dart:collection';

/// A memory- and CPU-efficient [Set] implementation optimized for short-lived
/// or small collections.
///
/// It avoids allocating backing collections until necessary, escalating its
/// internal storage strategy as elements are added without ever downgrading.
class EffectiveSet<E> extends SetBase<E> {
  final int _smallThreshold;

  _EffectiveSetMode _mode = _EffectiveSetMode.single;
  E? _value;
  List<E>? _list;
  Set<E>? _set;
  int _count = 0;

  /// Creates an empty [EffectiveSet].
  ///
  /// The [smallThreshold] defines the maximum number of elements stored in
  /// an internal [List] before upgrading to a full [Set] (defaults to `5`).
  EffectiveSet({int smallThreshold = 5}) : _smallThreshold = smallThreshold {
    if (smallThreshold < 1) {
      throw ArgumentError.value(
        smallThreshold,
        'smallThreshold',
        'Must be at least 2',
      );
    }
  }

  /// Creates an [EffectiveSet] containing all [elements].
  factory EffectiveSet.of(Iterable<E> elements, {int smallThreshold = 5}) {
    final result = EffectiveSet<E>(smallThreshold: smallThreshold);
    result.addAll(elements);
    return result;
  }

  @override
  Iterator<E> get iterator {
    return switch (_mode) {
      _EffectiveSetMode.single => _count == 1
          ? _SingleValueIterator<E>(_value as E)
          : _EmptyIterator<E>(),
      _EffectiveSetMode.small => _list!.iterator,
      _EffectiveSetMode.normal => _set!.iterator,
    };
  }

  @override
  int get length => _count;

  @override
  bool add(E value) {
    switch (_mode) {
      case _EffectiveSetMode.single:
        if (_count == 0) {
          _value = value;
          _count = 1;
          return true;
        }

        if (_value == value) {
          return false;
        }

        // Upgrade directly to normal mode if smallThreshold is 1.
        if (_smallThreshold == 1) {
          _set = <E>{_value as E, value};
          _value = null;
          _count = 2;
          _mode = _EffectiveSetMode.normal;
          return true;
        }

        // Upgrade from single value to small list.
        _list = <E>[_value as E, value];
        _value = null;
        _count = 2;
        _mode = _EffectiveSetMode.small;
        return true;

      case _EffectiveSetMode.small:
        final list = _list!;
        if (list.contains(value)) {
          return false;
        }

        if (_count < _smallThreshold) {
          list.add(value);
          _count++;
          return true;
        }

        // Reached smallThreshold -> upgrade to a full Set.
        _set = <E>{...list, value};
        _list = null;
        _count++;
        _mode = _EffectiveSetMode.normal;
        return true;

      case _EffectiveSetMode.normal:
        final added = _set!.add(value);
        if (added) {
          _count++;
        }

        return added;
    }
  }

  @override
  void clear() {
    _value = null;
    _list?.clear();
    _set?.clear();
    _count = 0;
  }

  @override
  bool contains(Object? element) {
    return switch (_mode) {
      _EffectiveSetMode.single => _count == 1 && _value == element,
      _EffectiveSetMode.small => _list!.contains(element),
      _EffectiveSetMode.normal => _set!.contains(element),
    };
  }

  @override
  E? lookup(Object? element) {
    switch (_mode) {
      case _EffectiveSetMode.single:
        return (_count == 1 && _value == element) ? _value : null;

      case _EffectiveSetMode.small:
        for (final item in _list!) {
          if (item == element) return item;
        }

        return null;
      case _EffectiveSetMode.normal:
        return _set!.lookup(element);
    }
  }

  @override
  bool remove(Object? value) {
    switch (_mode) {
      case _EffectiveSetMode.single:
        if (_count == 1 && _value == value) {
          _value = null;
          _count = 0;
          return true;
        }

        return false;

      case _EffectiveSetMode.small:
        final removed = _list!.remove(value);
        if (removed) {
          _count--;
        }

        return removed;

      case _EffectiveSetMode.normal:
        final removed = _set!.remove(value);
        if (removed) {
          _count--;
        }

        return removed;
    }
  }

  @override
  Set<E> toSet() {
    return switch (_mode) {
      _EffectiveSetMode.single => _count == 1 ? <E>{_value as E} : <E>{},
      _EffectiveSetMode.small => Set<E>.of(_list!),
      _EffectiveSetMode.normal => Set<E>.of(_set!),
    };
  }
}

enum _EffectiveSetMode {
  /// Stores 0 or 1 element directly in the [_value] field.
  single,

  /// Stores elements in a [List] up to [_smallThreshold].
  small,

  /// Stores elements in a standard [Set] after exceeding [_smallThreshold].
  normal,
}

/// A stateless iterator for an empty collection.
final class _EmptyIterator<E> implements Iterator<E> {
  const _EmptyIterator();

  @override
  E get current {
    throw StateError('No element');
  }

  @override
  bool moveNext() {
    return false;
  }
}

/// A zero-overhead iterator for a single element.
final class _SingleValueIterator<E> implements Iterator<E> {
  final E _value;
  int _state = 0; // 0: before start, 1: at element, 2: finished

  _SingleValueIterator(this._value);

  @override
  E get current {
    if (_state == 1) {
      return _value;
    }

    throw StateError('No element');
  }

  @override
  bool moveNext() {
    if (_state == 0) {
      _state = 1;
      return true;
    }

    _state = 2;
    return false;
  }
}
