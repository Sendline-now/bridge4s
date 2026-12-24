# Design

## Two type classes for effects

`Effect[F]` is what a library needs to describe work: values, errors, finalizers, clocks and loops. On cats-effect `Sync` is enough for it.

`AsyncEffect[F]` adds what needs a scheduler: `sleep`, `race`, `start`, `uncancelable`, `fromCompletableFuture` and calls that block, `blocking` and `interruptible`. On cats-effect it takes `Async`.

Ask for the smaller one. It is not a replacement for cats-effect type classes: there are no laws, no `Applicative` hierarchy and no syntax. It has the operations a client library uses.

## Calls that block

`interruptible(body)` runs code that blocks where it may block. Canceling it interrupts the thread and waits until the body has ended, so a connection is never closed under a thread that still reads from it. `blocking(body)` is for code that must not be interrupted, such as closing that connection: canceling it waits for the body.

cats-effect and ZIO have pools for this. rapid on Java 21 and ox run the body on the virtual thread they already have. Kyo, and rapid on Java 17, hand it to a shared pool of daemon threads that grows with the number of calls. A body that ignores interruption delays the cancellation until it ends.

On Kyo the wait for a canceled body holds the thread that runs the finalizer. Waiting without a thread needs a `Scope` for every call, which cost about 80 µs each on a stream of small chunks.

## An instance of your own

`DelegatingEffect` passes every operation to another instance. Extend it to change a few of them, for example `sleep` and `monotonic` in a test with a clock of its own.

## Streams

`StreamBridge[F, S]` has two operations. `unfoldChunks` makes a stream from a source that is opened, pulled for chunks and closed. `foldChunks` reads a stream in chunks of a given size. They are enough for a cursor, a paged query and a bulk write.

`Streamable[S, A]` is evidence that elements of type `A` can be streamed. It carries nothing on four runtimes. Kyo needs a `Tag` of the element type, which can only be derived where that type is known, so a generic library asks its caller for a `Streamable`.

The interface is in `runtime4s-core`: it is small, and every library needs the core anyway.

## Promises

`behavior/` holds one suite, and every runtime passes it.

1. Building an effect runs nothing. A `CompletableFuture` is created when the effect runs, and again on each run.
2. An exception thrown by a function given to `map`, `flatMap`, `suspend`, `handleErrorWith` or `bracketCase` becomes an error of the effect.
3. `handleErrorWith`, `attempt` and `attemptAll` never see a cancellation.
4. A finalizer runs once: after success, an error or a cancellation. If it fails after a success, its error is the result. If it fails after an error, its error is added to the first one as suppressed.
5. `bracketCase` acquires without interruption, so what was acquired is always released.
6. A failed future raises its cause, not a `CompletionException` or `ExecutionException`. Canceling the effect cancels the future.
7. Canceling `interruptible` interrupts its body, canceling `blocking` does not, and both wait until the body has ended.
8. `race` returns the first result, whether a value or an error, and cancels the other side.
9. `Fiber.cancel` returns after the finalizers of the fiber. `Fiber.join` of a canceled fiber raises a `CancellationException`.
10. `tailRecM`, `forever` and `foreach` use constant stack and memory.
11. A stream opens its source when it runs, hands over a chunk before pulling the next one, does not pull after the end, and closes the source once.

## Where runtimes differ

**Errors that are not failures.** ZIO separates failures from defects. `handleErrorWith` and `attempt` leave a defect alone, as ZIO users expect. `attemptAll` takes both, for code that must survive anything, such as a worker that runs jobs of others. On the other runtimes `attemptAll` is `attempt`. A finalizer sees a defect as `ExitCase.Errored`.

**rapid on Java 17.** rapid cancels by interrupting a thread, and before Java 21 it runs on a pool where a waiting task has no thread. There a wait for a future holds its thread for up to 5 ms, then checks the future at growing pauses of up to 50 ms, so that it can be canceled. A future that takes longer than 5 ms is noticed that much later.

**ox.** There is no effect value: `Direct[A]` is a function that needs an `Ox` scope, and passing it to `map` runs it. Two consequences:

- `flatMap` recursion uses the stack. Loop with `tailRecM`, `forever` or `foreach`, which are `while` loops here.
- A fiber lives in the scope that started it and ends with that scope.

A `DirectFlow` keeps the scope it was made in, so run it inside that scope.

**How a source learns the end.** `release` gets `Errored` when a pull failed and `Canceled` when a pull was interrupted, on every runtime. A reader that takes a few elements and stops is `Succeeded`. When the reader itself fails or is canceled between two pulls, some runtimes report that and some report `Succeeded`. Close the source in every case, and use the `ExitCase` for logs and metrics.

**Kyo returns before the source is closed.** After `take` the result can arrive a moment before the release has finished.
