import 'dart:collection';

/// Bounded FIFO buffer for temporarily deferring incoming messages of type [Msg]
/// while an actor is initializing, awaiting a restart, or busy.
class StashBuffer<Msg> {
  /// Maximum number of messages this buffer can hold before throwing a
  /// [StateError].
  final int capacity;

  final ListQueue<Msg> _queue = ListQueue<Msg>();

  /// Creates a bounded [StashBuffer] with the given positive [capacity].
  ///
  /// Throws an [ArgumentError] if [capacity] is less than or equal to zero.
  StashBuffer({required this.capacity}) {
    if (capacity <= 0) {
      throw ArgumentError.value(
          capacity, 'capacity', 'Must be greater than zero.');
    }
  }

  /// Whether the buffer currently contains no stashed messages.
  bool get isEmpty {
    return _queue.isEmpty;
  }

  /// Whether the number of stashed messages has reached [capacity].
  bool get isFull {
    return _queue.length == capacity;
  }

  /// Whether the buffer currently holds at least one stashed message.
  bool get isNotEmpty {
    return _queue.isNotEmpty;
  }

  /// Number of messages currently buffered.
  int get length {
    return _queue.length;
  }

  /// Discards all buffered messages without returning or delivering them.
  void clear() {
    _queue.clear();
  }

  /// Removes and returns all buffered messages in FIFO order.
  List<Msg> drain() {
    if (_queue.isEmpty) {
      return const [];
    }

    final items = _queue.toList(growable: false);
    _queue.clear();
    return items;
  }

  /// Appends [message] to the tail of the buffer until it can be processed.
  ///
  /// Throws a [StateError] if the buffer has already reached [capacity].
  void enqueue(Msg message) {
    if (_queue.length >= capacity) {
      throw StateError(
          'StashBuffer overflow: exceeded capacity of $capacity messages.');
    }

    _queue.addLast(message);
  }
}
