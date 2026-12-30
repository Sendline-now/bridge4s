# Testing

[← back to the README](../README.md) · [all guides](README.md)

## Change a few operations

`DelegatingEffect` passes every operation to another instance. Override what the test needs. With this clock a `Retry` with
pauses of an hour ends at once:

```scala
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.*

import bridge4s.{AsyncEffect, DelegatingEffect}

final class NoWaiting[F[*]](underlying: AsyncEffect[F]) extends DelegatingEffect[F](underlying):
  private val now: AtomicReference[FiniteDuration] = AtomicReference(Duration.Zero)

  override def monotonic: F[FiniteDuration]             = delay(now.get)
  override def sleep(duration: FiniteDuration): F[Unit] = delay(now.updateAndGet(_ + duration): Unit)
```

`timeout`, `foreach`, `onError` and the other operations made of simpler ones use your overrides.

## Write an instance

Implement `Effect` or `AsyncEffect` for a type of your own, for example `Try` in a synchronous test.

* `tailRecM` must not grow the stack. When `flatMap` runs its function at once, as it does on `Try`, use a loop.
* End `guaranteeCase` and `bracketCase` with `runFinalizer`. It adds the error of a finalizer to the first one.

[behavior](../behavior/src/main/scala/bridge4s/behavior) has the suite that the instances of bridge4s pass.
