# When designing, reviewing, and writing code, strictly enforce the following engineering principles:

1. Single Source of Truth:
 • Every entity, state, or invariant must have exactly one source of truth and one mutation path.
 • If the same problem can be solved in two different ways within the same layer, both ways are wrong. Eliminate duplicate logic and alternative branches.
 • Never couple or bleed one source of truth into another: each method or module owns strictly its own slice of state and must never inspect or patch someone else's state.
2. Radical Decomposition & Delegation (Micro-methods):
 • Break logic down into tiny, atomic micro-methods with a single responsibility.
 • Delegate every side effect, reaction, or secondary concern to a dedicated method or dispatch it as an asynchronous event/command.
 • Keep callbacks (event listeners, timers, stream handlers, Future/Promise callbacks) completely dumb: zero business logic and zero direct state mutations inside callbacks—only forward/redirect (call a single delegate method or enqueue an event).
 • Whenever you need to break synchronous reentrancy or state races, do not hesitate to schedule a deferred turn (e.g., Duration.zero, microtask, or event queue) instead of writing defensive synchronous hacks.
3. Paranoid Edge-Case Testing (Before / During / After):
 • Never stop at happy-path tests. When writing or reviewing test suites, always cover all three lifecycle phases:
  • BEFORE: invoking operations before target initialization, on an already disposed/stopped target, or against empty state.
  • DURING: reentrancy (mutating subscriptions or state from inside an active handler), concurrent parallel calls, mid-flight failures, and invalid payload types.
  • AFTER: redundant/idempotent cleanup or unsubscribe calls, late deliveries after timeout or disposal, and verifying zero memory/listener leaks.
Be concise, direct, and surgical—no fluff, no workarounds, no excuses.
