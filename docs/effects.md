# Effects

[← back to the README](../README.md) · [all guides](README.md)

Ask for `Effect[F]` when it is enough. On `cats-effect` it needs only `Sync`, while `AsyncEffect[F]` needs `Async`.

## Effect

| Operation | What it does |
| --- | --- |
| `pure`, `unit`, `delay`, `suspend` | make an effect from a value, a side effect or another effect |
| `map`, `flatMap`, `void`, `whenA` | combine effects |
| `raiseError`, `fromEither` | fail |
| `handleErrorWith`, `recoverWith`, `attempt`, `attemptAll` | handle an error |
| `guarantee`, `guaranteeCase`, `onError` | run something at the end |
| `bracket`, `bracketCase` | acquire a resource, use it and release it |
| `tailRecM`, `foreach`, `forever` | loop without growing the stack |
| `monotonic`, `realTime` | read a clock |

## AsyncEffect

| Operation | What it does |
| --- | --- |
| `sleep` | wait without holding a thread |
| `timeout`, `timeoutTo` | cancel what takes too long, then fail or run something else |
| `race` | return the first result and cancel the other side |
| `start` | run in the background; the `Fiber` has `join` and `cancel` |
| `startDetached` | the same, for work that has to outlive the caller, such as a request that several callers wait for |
| `fromCompletableFuture` | wait for a Java future |
| `interruptible`, `blocking` | call code that blocks its thread |
| `uncancelable` | finish even when canceled |

## Errors

Use `recoverWith` for some errors and `handleErrorWith` for all of them. A `case` that covers only some errors compiles in
`handleErrorWith` too, but replaces the others with a `MatchError`.

This reads from a replica when the primary is slow or its connection fails:

```scala
import java.io.IOException

import scala.concurrent.duration.FiniteDuration

import bridge4s.AsyncEffect

final class Replicas[F[*], A](primary: F[A], replica: F[A], limit: FiniteDuration)(using F: AsyncEffect[F]):
  def read: F[A] =
    F.recoverWith(F.timeoutTo(primary, limit)(replica)) { case _: IOException => replica }
```

No handler sees the cancellation of its own fiber.

## Blocking calls and resources

`import bridge4s.syntax.*` adds `map` and `flatMap` to `F[A]`, so steps can be a `for`. This runs an action under the lock
of a file:

```scala
import java.nio.file.Path
import java.nio.channels.FileChannel
import java.nio.file.StandardOpenOption.{CREATE, WRITE}

import scala.concurrent.duration.FiniteDuration

import bridge4s.AsyncEffect
import bridge4s.syntax.*

final class Exclusive[F[*]](file: Path, limit: FiniteDuration)(using F: AsyncEffect[F]):
  def apply[A](action: F[A]): F[A] =
    F.bracket(F.blocking(FileChannel.open(file, CREATE, WRITE))) { channel =>
      for
        _     <- F.timeout(F.interruptible(channel.lock()), limit)
        value <- action
      yield value
    }(channel => F.blocking(channel.close()))
```

* **`interruptible`** interrupts the thread when it is canceled. Use it for a wait.
* **`blocking`** always runs to its end. Use it for what must not stop halfway, such as closing a file.

Let an `InterruptedException` out of an `interruptible` body: if the body returns a value instead, `rapid` and `ox` go on
as if nothing was canceled. Put cleanup that blocks into a `release`, not into a `finally` of the body, where
`cats-effect` and `ZIO` interrupt it again.

## Timeouts

`timeout` raises a `java.util.concurrent.TimeoutException`. It returns after the canceled effect has run its finalizers, so
nothing is left behind.

It cannot cut short `blocking`, `uncancelable` or the acquisition of a `bracket`. In the example above the file is opened
without a limit, and only the wait for the lock has one.

## Futures

`fromCompletableFuture` cancels the future together with the effect. When others wait for the same future, pass
`shared.copy()`.

## Loops

Loop with `tailRecM`, `foreach` or `forever`. They use constant stack on every runtime and can be canceled between steps.
Recursion through `flatMap` overflows the stack on `ox`.
