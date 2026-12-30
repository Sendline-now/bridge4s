# Design

[Back to the README](README.md)

## Promises

One suite in `behavior/` checks these, and every runtime passes it. The exceptions are in [Runtimes](docs/runtimes.md).

1. Building an effect runs nothing, and calls no function given to it, not even over `pure`. A `CompletableFuture` is created when the effect runs, and again on each run.
2. An exception thrown by a function given to `map`, `flatMap`, `suspend`, `handleErrorWith` or `bracketCase` becomes an error of the effect.
3. `handleErrorWith`, `attempt` and `attemptAll` never see the cancellation of their own fiber.
4. A finalizer runs once: after success, an error or a cancellation. If it fails after a success, its error is the result. If it fails after an error, its error is added to the first one as suppressed. If it fails after a cancellation, its error is dropped: report it inside the finalizer if you need it.
5. `bracketCase` acquires without interruption, so what was acquired is always released. A fiber canceled inside `uncancelable`, `blocking`, an acquisition or a finalizer ends where that part ends: nothing after it runs, and a resource acquired meanwhile is released without being used.
6. A failed future raises its cause, not a `CompletionException` or `ExecutionException`. Canceling the effect cancels the future. For a future that others wait for too, pass `shared.copy()`, or the first one canceled ends it for all.
7. Canceling `interruptible` interrupts its body at least once, canceling `blocking` does not, and both wait until the body has ended.
8. `race` returns the first result, whether a value or an error, after it has canceled the other side and that side has ended. A canceled `race` ends after both sides. So a resource around a `race` is never closed under a side that still uses it.
9. `Fiber.cancel` returns after the finalizers of the fiber, also when it is called again after the first caller was canceled. `Fiber.join` of a canceled fiber raises a `CancellationException`. Canceling whoever joins a fiber leaves the fiber running.
10. `tailRecM`, `forever` and `foreach` use constant stack and memory, and can be canceled between two steps even if no step ever waits. A long loop lets others run.
11. A stream opens its source when it runs, calls `pull` anew for every chunk, hands over a chunk before pulling the next one, does not pull after the end, and closes the source once.
12. When a source ends, or a pull fails, the source is closed before the stream goes on, and rule 4 holds for an error of that release.
13. `null` is a value like any other, so a `CompletableFuture[Void]` works. A `sleep` of zero or less returns at once.

## Why two type classes

`Effect` is what a library needs to describe work, and `Sync` is enough for it. `AsyncEffect` needs a scheduler. A library
that asks for the smaller one also runs where only `Sync` exists.

## Why streams have two operations

A cursor, a paged query and a bulk write need no more. Everything else a user does with the native stream. The interface is
in the core because it is small and has no dependencies.

## Why cancellation waits

A `race`, a `timeout` and `Fiber.cancel` return only after the canceled side has ended. If they returned at once, a
connection could be closed under a thread that still reads from it. The price is that code which ignores interruption
delays its cancellation.

On Kyo that wait holds a thread. Waiting without one needs a `Scope` for every call, which cost about 80 µs each on a
stream of small chunks.
