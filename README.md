<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="logos/bridge4s-dark.svg">
    <img src="logos/bridge4s-light.svg" alt="bridge4s" height="96">
  </picture>
</p>

# bridge4s

Write a `Scala 3` library once and let its users run it on `cats-effect`, `ZIO`, `Kyo`, `rapid` or `ox`, with the
streams of that runtime. An application does not need bridge4s: it uses its runtime directly.

[![CI](https://github.com/sendline-now/bridge4s/actions/workflows/ci.yml/badge.svg)](https://github.com/sendline-now/bridge4s/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/now.sendline/bridge4s-core_3?color=blue)](https://central.sonatype.com/search?q=bridge4s)
[![Scala 3](https://img.shields.io/badge/Scala-3-blue)](https://www.scala-lang.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

If bridge4s saves you time, a ⭐ on GitHub helps other Scala developers find it.

## What you get

* **Two small type classes.** `Effect` has values, errors, finalizers and loops. `AsyncEffect` adds `sleep`, `race`,
  fibers, timeouts, futures and blocking calls.
* **Streams.** `StreamBridge` turns a cursor or a paged query into a native stream, and reads a native stream in chunks.
* **The same behavior everywhere.** Every runtime passes one test suite for cancellation, finalizers and errors.
* **ox as well.** The library code that returns `IO` on `cats-effect` is plain blocking code on `ox`.
* **A core without dependencies.** Your library does not bring a runtime its user has not chosen.

## Quick start

A library depends on the core:

```scala
libraryDependencies += "now.sendline" %% "bridge4s-core" % "1.0.0"
```

It takes `F` from its user:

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

An application adds the module of its runtime and imports the instances. With `bridge4s-cats`:

```scala
import scala.concurrent.duration.*

import cats.effect.IO

import bridge4s.CatsInstances.given

object CatsRetry:
  def page(load: IO[String]): IO[String] =
    Retry[IO](attempts = 3, pause = 100.millis)(load)
```

With `bridge4s-zio`:

```scala
import scala.concurrent.duration.*

import zio.Task

import bridge4s.ZioInstances.given

object ZioRetry:
  def page(load: Task[String]): Task[String] =
    Retry[Task](attempts = 3, pause = 100.millis)(load)
```

With `bridge4s-ox`:

```scala
import scala.concurrent.duration.*

import ox.supervised

import bridge4s.Direct

import bridge4s.OxInstances.given

object OxRetry:
  def page(load: () => String): String =
    supervised(Retry[Direct](attempts = 3, pause = 100.millis)(load()))
```

## Give your users one import

Every object with instances has a trait of the same name. Extend it in your library, and your users never import
bridge4s:

```scala
object MyLibrary:
  type Effect[F[*]] = bridge4s.AsyncEffect[F]

  object ZioInstances extends bridge4s.ZioInstances
```

## Choose a runtime

| Module | Effect | Stream | Import | Java |
| --- | --- | --- | --- | --- |
| `bridge4s-cats` | any `F` with `Sync` or `Async` | | `bridge4s.CatsInstances.given` | 17 |
| `bridge4s-fs2` | the same | `fs2.Stream` | `bridge4s.Fs2Instances.given` | 17 |
| `bridge4s-zio` | `zio.Task` | | `bridge4s.ZioInstances.given` | 17 |
| `bridge4s-zio-streams` | the same | `ZStream` | `bridge4s.ZioStreamsInstances.given` | 17 |
| `bridge4s-kyo` | `KIO[A] = A < (Async & Abort[Throwable])` | `kyo.Stream` | `bridge4s.KyoInstances.given` | 25 |
| `bridge4s-rapid` | `rapid.Task` | `rapid.Stream` | `bridge4s.RapidInstances.given` | 17 |
| `bridge4s-ox` | `Direct[A] = Ox ?=> A` | `ox.flow.Flow` | `bridge4s.OxInstances.given` | 21 |

## Documentation

| Guide | Read it when you want to |
| --- | --- |
| [Effects](docs/effects.md) | handle errors, set a timeout, call blocking code or hold a resource |
| [Streams](docs/streams.md) | return a stream from a library, or read one in batches |
| [Runtimes](docs/runtimes.md) | know what differs on ZIO, Kyo, rapid and ox |
| [Testing](docs/testing.md) | test with a clock of your own, or write an instance |

[DESIGN.md](DESIGN.md) lists what every runtime promises.

## Compatibility

Scala 3.9 or newer. [COMPATIBILITY.md](COMPATIBILITY.md) lists the tested versions and the rules for releases,
[CHANGELOG.md](CHANGELOG.md) the changes.

## Limitations

* **Not a replacement for the cats-effect type classes.** There are no laws and no hierarchy, only the operations a
  client library uses.
* **It does not mix runtimes.** A program stays on the one it has chosen.
* **Kyo is a release candidate,** so `bridge4s-kyo` may change with each of its versions.
* **On `ox` there is no effect value,** and **on Java 17 `rapid` cancels late.** [Runtimes](docs/runtimes.md) has the details.

## How it compares

* **`cats.effect.Async`** has laws, more operations and a large ecosystem. A library written against it brings
  cats-effect to every user: on `ZIO` through [zio-interop-cats](https://github.com/zio/interop-cats), and there is no
  instance for the plain code of `ox`.
* **One implementation per runtime** can use everything the runtime has. You write and test each of them.

## Contributing

Bug reports and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) explains how to build and test the project.
The [code of conduct](CODE_OF_CONDUCT.md) applies everywhere; please report security issues per [SECURITY.md](SECURITY.md)
and not in a public issue.

## License

Apache 2.0, see [LICENSE](LICENSE).
