<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="logos/bridge4s-dark.svg">
    <img src="logos/bridge4s-light.svg" alt="bridge4s" height="96">
  </picture>
</p>

# bridge4s

One interface for cats-effect, ZIO, Kyo, rapid and ox, with their streams. It is for authors of Scala 3 libraries:
write the library once, and its users run it on the runtime they already have.

Applications do not need it: use your runtime directly. It does not turn the effects of one runtime into those of another
either: a program stays on the one it has chosen.

[![CI](https://github.com/sendline-now/bridge4s/actions/workflows/ci.yml/badge.svg)](https://github.com/sendline-now/bridge4s/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/now.sendline/bridge4s-core_3?color=blue)](https://central.sonatype.com/search?q=bridge4s)
[![Scala 3](https://img.shields.io/badge/Scala-3-blue)](https://www.scala-lang.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

## Modules

| Module | Runtime | Stream | Java |
| --- | --- | --- | --- |
| `bridge4s-core` | the interfaces, no dependencies | | 17 |
| `bridge4s-cats` | any `F` with `Sync` or `Async` | | 17 |
| `bridge4s-fs2` | adds fs2 to `bridge4s-cats` | `fs2.Stream` | 17 |
| `bridge4s-zio` | `zio.Task` | | 17 |
| `bridge4s-zio-streams` | adds ZIO Streams to `bridge4s-zio` | `ZStream` | 17 |
| `bridge4s-kyo` | `KIO[A] = A < (Async & Abort[Throwable])` | `kyo.Stream` | 25 |
| `bridge4s-rapid` | `rapid.Task` | `rapid.Stream` | 17 |
| `bridge4s-ox` | `Direct[A] = Ox ?=> A` | `ox.flow.Flow` | 21 |

fs2 and ZIO Streams are separate modules because they are separate dependencies. Kyo, rapid and ox bring their own
streams.

## Write a library

The library depends on the core only:

```scala
libraryDependencies += "now.sendline" %% "bridge4s-core" % "1.0.0"
```

Ask for `Effect[F]` to describe work, or for `AsyncEffect[F]` when it has to sleep, race, start a fiber, wait for a
`CompletableFuture` or call code that blocks a thread.

```scala
import scala.concurrent.duration.*

import bridge4s.AsyncEffect

final class Retry[F[*]](attempts: Int, pause: FiniteDuration)(using F: AsyncEffect[F]):
  def apply[A](action: F[A]): F[A] =
    F.tailRecM(1) { attempt =>
      F.flatMap(F.attempt(action)) {
        case Right(value)                  => F.pure(Right(value))
        case Left(_) if attempt < attempts => F.map(F.sleep(pause))(_ => Left(attempt + 1))
        case Left(error)                   => F.raiseError(error)
      }
    }
```

`import bridge4s.syntax.*` adds `map` and `flatMap` to `F[A]`, so steps in a row can be a `for`. This one runs an action
while it holds the lock of a file:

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

`interruptible` is for a call that a cancellation may interrupt, here the wait for the lock. `blocking` is for one that
must reach its end, such as closing the file. `timeout` cancels what is late and returns after its finalizers.

## Use it on a runtime

An application adds the module of its runtime and imports the instances. On cats-effect that is `bridge4s-cats`:

```scala
import scala.concurrent.duration.*

import cats.effect.IO

import bridge4s.CatsInstances.given

object CatsRetry:
  def page(load: IO[String]): IO[String] =
    Retry[IO](attempts = 3, pause = 100.millis)(load)
```

On ox, with `bridge4s-ox`, the same library takes plain code inside a scope:

```scala
import scala.concurrent.duration.*

import ox.supervised

import bridge4s.Direct

import bridge4s.OxInstances.given

object OxRetry:
  def page(load: () => String): String =
    supervised(Retry[Direct](attempts = 3, pause = 100.millis)(load()))
```

| Runtime | Import |
| --- | --- |
| cats-effect | `bridge4s.CatsInstances.given` |
| cats-effect with fs2 | `bridge4s.Fs2Instances.given` |
| ZIO | `bridge4s.ZioInstances.given` |
| ZIO with ZIO Streams | `bridge4s.ZioStreamsInstances.given` |
| Kyo | `bridge4s.KyoInstances.given` |
| rapid | `bridge4s.RapidInstances.given` |
| ox | `bridge4s.OxInstances.given` |

## Streams

`StreamBridge` makes a stream from a source that is opened, pulled for chunks and closed, and reads a stream in
chunks. This one loads pages until the first empty one:

```scala
import java.util.concurrent.atomic.AtomicInteger

import bridge4s.Effect
import bridge4s.streams.{StreamBridge, Streamable}

final class Pages[F[*], S[*]](using F: Effect[F], streams: StreamBridge[F, S]):
  def rows[A](load: Int => F[Vector[A]])(using Streamable[S, A]): S[A] =
    streams.unfoldChunks(F.delay(AtomicInteger(0)))((_, _) => F.unit) { page =>
      F.map(F.suspend(load(page.getAndIncrement())))(rows => Option.when(rows.nonEmpty)(rows))
    }
```

```scala
import fs2.Stream
import cats.effect.IO

import bridge4s.CatsStream

import bridge4s.Fs2Instances.given

object Fs2Pages:
  def names(load: Int => IO[Vector[String]]): Stream[IO, String] =
    Pages[IO, CatsStream[IO]].rows(load)
```

## Give your users one import

Every object with instances has a trait of the same name. Extend it in a module of your library, and its users never
see bridge4s:

```scala
object MyLibrary:
  type Effect[F[*]] = bridge4s.AsyncEffect[F]

  object ZioInstances extends bridge4s.ZioInstances
```

Code that uses two such libraries asks for the `Effect` of one of them. Both names mean the same type, so two of them in
one signature are two instances, and the compiler calls them ambiguous.

## Test a library

`DelegatingEffect` passes every operation to another instance. Extend it to change a few. With this one a test of
`Retry` with pauses of an hour ends at once:

```scala
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.*

import bridge4s.{AsyncEffect, DelegatingEffect}

final class NoWaiting[F[*]](underlying: AsyncEffect[F]) extends DelegatingEffect[F](underlying):
  private val now: AtomicReference[FiniteDuration] = AtomicReference(Duration.Zero)

  override def monotonic: F[FiniteDuration]             = delay(now.get)
  override def sleep(duration: FiniteDuration): F[Unit] = delay(now.updateAndGet(_ + duration): Unit)
```

## What it promises

Cancellation, finalizers and errors behave the same on every runtime, and one suite of tests checks it. The promises,
and the places where runtimes differ, are in [DESIGN.md](DESIGN.md).

## Limitations

* **No laws and no hierarchy.** This is not a replacement for the cats-effect type classes. It has the operations a client
  library uses, and `map` and `flatMap` are all the syntax there is.
* **On ox there is no effect value.** Passing `Direct[A]` to `map` runs it. Loop with `tailRecM`, `forever` or
  `foreach`, because recursion through `flatMap` uses the stack. With `-Wvalue-discard` a result you do not need is
  dropped with `val _ =`: a `: Unit` after a `Direct[A]` does not silence the warning.
* **rapid on Java 17 notices some things late:** a slow future by up to 50 ms, and a cancellation that comes inside
  `uncancelable` only at the next sleep, wait or loop step. On Java 21 it does not.
* **Native rapid streams stop late.** `take(n)` waits for one more element, `takeWhile` after `flatMap` ends only the
  inner stream, and a `flatMap` that stops early leaves inner sources open. `foldChunks` has none of these problems. See
  [DESIGN.md](DESIGN.md).
* **Kyo is a release candidate,** so `bridge4s-kyo` may break with any of its versions.

## Requirements

Scala 3.9 or newer, and the Java version of the module. [COMPATIBILITY.md](COMPATIBILITY.md) lists the tested versions,
[CHANGELOG.md](CHANGELOG.md) the changes. Every code block on this page is a
[compiled source](examples/src/main/scala/bridge4s/examples).

## Contributing

Bug reports and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md). This project follows the
[Contributor Covenant](CODE_OF_CONDUCT.md). Report security issues as [SECURITY.md](SECURITY.md) says, not in a public
issue.

## License

Apache 2.0, see [LICENSE](LICENSE).
