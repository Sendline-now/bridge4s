# runtime4s

One interface for cats-effect, ZIO, Kyo, rapid and ox.

runtime4s is for authors of Scala 3 libraries. Write the library once against `Effect`, `AsyncEffect` and `StreamBridge`, and its users run it on the runtime they already have. Applications do not need it: use your runtime directly.

> Work in progress, nothing is published yet.

## Modules

| Module | Runtime | Stream | Java |
| --- | --- | --- | --- |
| `runtime4s-core` | the interfaces, no dependencies | | 17 |
| `runtime4s-cats` | any `F` with `Sync` or `Async` | | 17 |
| `runtime4s-fs2` | adds fs2 to `runtime4s-cats` | `fs2.Stream` | 17 |
| `runtime4s-zio` | `zio.Task` | | 17 |
| `runtime4s-zio-streams` | adds ZIO Streams to `runtime4s-zio` | `ZStream` | 17 |
| `runtime4s-kyo` | `KIO[A] = A < (Async & Abort[Throwable])` | `kyo.Stream` | 25 |
| `runtime4s-rapid` | `rapid.Task` | `rapid.Stream` | 17 |
| `runtime4s-ox` | `Direct[A] = Ox ?=> A` | `ox.flow.Flow` | 21 |

fs2 and ZIO Streams are separate modules because they are separate dependencies. Kyo, rapid and ox bring their own streams.

## A library

It depends on `runtime4s-core` only:

```scala
import scala.concurrent.duration.*

import runtime4s.AsyncEffect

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

## An application

It adds the module of its runtime and imports the instances:

```scala
import cats.effect.IO
import runtime4s.CatsInstances.given

val retry = Retry[IO](attempts = 3, pause = 100.millis)
val page  = retry(IO.blocking(load()))
```

With ox the same library reads as plain code inside a scope:

```scala
import ox.supervised
import runtime4s.Direct
import runtime4s.OxInstances.given

val page = supervised(Retry[Direct](attempts = 3, pause = 100.millis)(load()))
```

| Runtime | Import |
| --- | --- |
| cats-effect | `runtime4s.CatsInstances.given` |
| cats-effect with fs2 | `runtime4s.Fs2Instances.given` |
| ZIO | `runtime4s.ZioInstances.given` |
| ZIO with ZIO Streams | `runtime4s.ZioStreamsInstances.given` |
| Kyo | `runtime4s.KyoInstances.given` |
| rapid | `runtime4s.RapidInstances.given` |
| ox | `runtime4s.OxInstances.given` |

A library can also re-export them, so its users see one import: every object above has a trait of the same name to extend.

## What it promises

The same suite of tests runs on every runtime. The promises, and the places where runtimes differ, are in [DESIGN.md](DESIGN.md).

## License

Apache 2.0, see [LICENSE](LICENSE).
