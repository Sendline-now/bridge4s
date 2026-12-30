# Design

## Two type classes for effects

`Effect[F]` is what a library needs to describe work: values, errors, finalizers, clocks and loops. On cats-effect `Sync` is enough for it.

`AsyncEffect[F]` adds what needs a scheduler: `sleep`, `race`, `start`, `uncancelable`, `fromCompletableFuture` and calls that block, `blocking` and `interruptible`. On cats-effect it takes `Async`.

Ask for the smaller one. It is not a replacement for cats-effect type classes: there are no laws and no `Applicative` hierarchy. It has the operations a client library uses.

`bridge4s.syntax` adds `map` and `flatMap` to an `F[A]`, for `for` in code that is generic in `F`. In code on one runtime use what that runtime has.

## Calls that block

`interruptible(body)` runs code that blocks where it may block. Canceling it interrupts the thread and waits until the body has ended, so a connection is never closed under a thread that still reads from it. `blocking(body)` is for code that must not be interrupted, such as closing that connection: canceling it waits for the body.

cats-effect and ZIO have pools for this. rapid on Java 21 and ox run the body on the virtual thread they already have. Kyo, and rapid on Java 17, hand it to a shared pool of daemon threads that grows with the number of calls. A body that ignores interruption delays the cancellation until it ends.

Clean up outside the body. cats-effect and ZIO interrupt the thread again and again until the body has ended, Kyo, rapid
and ox once. So a `catch` or `finally` inside the body that blocks, such as a rollback, is interrupted too on the first
two. Put it into the release of a `bracket`, with `blocking`.

Let an `InterruptedException` out of the body. On ox, and on rapid with Java 21, the body runs on the thread of the effect
itself, so a body that catches it and returns a value has swallowed the cancellation, and the effect goes on.

On Kyo the wait for a canceled body holds the thread that runs the finalizer. Waiting without a thread needs a `Scope` for every call, which cost about 80 µs each on a stream of small chunks.

## Handling some errors

`handleErrorWith` needs a function for every error. A `case` that covers some of them compiles, and then replaces the
others with a `MatchError`. `recoverWith` takes a partial function and keeps the errors it does not cover.

## Timeouts

`timeout` and `timeoutTo` are a `race` with a `sleep`, so they return after the late side has ended, with its finalizers
(promise 8). What cannot be canceled cannot be cut short either: the acquisition of a `bracket`, `blocking` and
`uncancelable`. A timeout around them fires when they end. Keep an acquisition short or give the call inside it a limit of
its own, and do slow opening in the first `pull` of a stream.

## An instance of your own

`DelegatingEffect` passes every operation to another instance. Extend it to change a few of them, for example `sleep` and `monotonic` in a test with a clock of its own.

`foreach`, `forever`, `bracket`, `guarantee`, `onError` and the other short ones are made of these operations, so they use the changed ones.

An instance from scratch has to write `tailRecM` itself, because `foreach` and `forever` are built on it. If `flatMap`
of your `F` runs its function at once, as `Try` does, recursion through it overflows the stack after some thousand steps:
use a `while` loop. `behavior/` in this repository has the suite that the instances here pass.

## Streams

`StreamBridge[F, S]` has two operations. `unfoldChunks` makes a stream from a source that is opened, pulled for chunks and closed. `foldChunks` reads a stream in chunks of a given size. They are enough for a cursor, a paged query and a bulk write.

`foldChunks` calls its step with a full chunk as soon as it has one, before the next pull. What is left goes to the step
only when the stream ends normally: after an error or a cancellation it is dropped, so a failed read never writes a
partial chunk. Steps that have run are not undone. Empty chunks of a source are skipped. A chunk size below one is an
`IllegalArgumentException`, raised before the source is opened.

`Streamable[S, A]` is evidence that elements of type `A` can be streamed. It carries nothing on four runtimes. Kyo needs a `Tag` of the element type, which can only be derived where that type is known, so a generic library asks its caller for a `Streamable`.

The interface is in `bridge4s-core`: it is small, and every library needs the core anyway.

## Promises

`behavior/` holds one suite, and every runtime passes it.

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

## Where runtimes differ

**Errors that are not failures.** ZIO separates failures from defects. `handleErrorWith` and `attempt` leave a defect alone, as ZIO users expect. A cause with both a failure and a defect counts as a defect, so that the defect is not lost. `attemptAll` takes both, for code that must survive anything, such as a worker that runs jobs of others. On the other runtimes `attemptAll` is `attempt`. A finalizer sees a defect as `ExitCase.Errored`.

**rapid on Java 17.** rapid cancels by interrupting a thread, and before Java 21 it runs on a pool where a waiting task has no thread. There a wait for a future holds its thread for up to 5 ms, then checks the future at growing pauses of up to 50 ms, so that it can be canceled. A future that takes longer than 5 ms is noticed that much later.

A cancellation that comes while a fiber has no thread is not delivered by rapid until that fiber sleeps. So `cancel` repeats it until the fiber has ended. A fiber that waits for the end of `uncancelable`, `blocking`, an acquisition or a finalizer has no thread either, and rapid does not tell it that it was canceled. There rule 5 holds only in part: what was acquired is released, but the fiber goes on until its next sleep, wait or loop step.

**Fatal errors.** An error that `scala.util.control.NonFatal` does not match, such as an `OutOfMemoryError` or a `LinkageError`, is left to the runtime. Some raise it as an error of the effect, some end the fiber with it, and the cats-effect runtime shuts down. There is no promise that finalizers run.

**An `InterruptedException` of your own.** rapid and ox cancel by interrupting a thread, so they take an `InterruptedException` for a cancellation, whoever threw it. On cats-effect and Kyo it is an error like any other. So it is on ZIO, except inside `interruptible`, where it cancels the fiber. Do not throw one to report a failure.

**Native streams of rapid 2.10.** Some limits come from `rapid.Stream` itself, so the adapter cannot lift them:

- `take(n)` asks for the element after the last one before it stops. On a live source it waits for that element. A
  `foldChunks` with a chunk size of 1 gets each element at once.
- `take` counts across runs: a stream value made with it gives its elements the first time it runs, and none after that.
- `takeWhile` after `flatMap` ends the inner stream only, and goes on with the next one.
- `flatMap` does not close its inner sources. A source of `unfoldChunks` that reached its end, or whose pull failed, has
  closed itself. One that was stopped early, by `take`, an error or a cancellation, stays open. `foldChunks` closes all
  of them however it ends, so read nested sources with it.
- A canceled `parForeach` does not stop its workers. Each of them handles the elements of the chunk at hand, and none
  pulls from the source again. On Java 17 the cancellation does not reach `parForeach` at all: it reads the source to its
  end, and whoever canceled it waits. Do not give it a source without an end there.

`parForeach` and `parFold` read one stream with several workers. On a stream of `unfoldChunks` each element goes to one
of them, and one at a time pulls the next chunk.

**ox.** There is no effect value: `Direct[A]` is a function that needs an `Ox` scope, and passing it to `map` runs it. The consequences:

- `flatMap` recursion uses the stack. Loop with `tailRecM`, `forever` or `foreach`, which are `while` loops here.
- A fiber lives in the scope that started it and ends with that scope.
- `break`, and `.ok()` of `ox.either`, leave a block with an exception. A finalizer sees `ExitCase.Errored`, so a transaction that is left this way is rolled back. `handleErrorWith` and `attempt` take it for an error too, so a retry around such a block swallows the jump.
- An acquisition, a finalizer and `uncancelable` run on a virtual thread of their own, so that nothing interrupts them. A `ThreadLocal` is empty there, and a lock belongs to the thread that took it. Fork locals of ox are passed on. rapid does the same.
- That thread costs about 8 µs for each finalizer, so keep them off the path of single elements. `onError` pays it only for an error.
- On Java 25 `supervised` wraps a `CancellationException` that leaves it in another one. Inside the scope you get the original.

A `DirectFlow` keeps the scope it was made in, so run it inside that scope.

**How a source learns the end.** `release` gets `Errored` when a pull failed and `Canceled` when a pull was interrupted, on every runtime. A reader that takes a few elements and stops is `Succeeded`. When the reader itself fails or is canceled between two pulls, some runtimes report that and some report `Succeeded`. Close the source in every case, and use the `ExitCase` for logs and metrics.

**A release that fails after an early stop.** When a reader stops before the end, the runtime closes the source, and an
error of that release goes where the runtime sends it. After `take`, fs2 raises it, ZIO Streams makes it a defect, Kyo
logs it, and rapid and ox drop it.

**Kyo returns before the source is closed.** After `take` the result can arrive a moment before the release has finished.
