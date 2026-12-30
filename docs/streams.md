# Streams

[← back to the README](../README.md) · [all guides](README.md)

`StreamBridge[F, S]` has two operations: `unfoldChunks` makes a stream and `foldChunks` reads one.

## Return a stream

A source is opened, pulled for chunks until it gives `None`, and closed. This one loads pages until the first empty one:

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

The user gets a native stream:

```scala
import fs2.Stream
import cats.effect.IO

import bridge4s.CatsStream

import bridge4s.Fs2Instances.given

object Fs2Pages:
  def names(load: Int => IO[Vector[String]]): Stream[IO, String] =
    Pages[IO, CatsStream[IO]].rows(load)
```

`Streamable[S, A]` comes with the instances. Ask for it in every method that makes or reads a stream: `Kyo` needs to know
the element type.

* The source is opened when the stream runs, and closed once, also after an error or a cancellation.
* The next chunk is pulled only after the last one was handed over.
* `release` gets an `ExitCase`. Use it for logs and metrics only: when a reader stops early, runtimes report different ones.

## Read in batches

```scala
import bridge4s.Effect
import bridge4s.streams.{StreamBridge, Streamable}

final class Batches[F[*], S[*]](size: Int)(using F: Effect[F], streams: StreamBridge[F, S]):
  def write[A](rows: S[A])(insert: IndexedSeq[A] => F[Unit])(using Streamable[S, A]): F[Int] =
    streams.foldChunks(rows, size, initial = 0)((written, batch) => F.map(insert(batch))(_ => written + batch.size))
```

A full batch goes to the step at once. The rest follows when the stream ends. After an error or a cancellation that rest is
dropped, and batches already written stay written.

## Streams of rapid

These limits come from `rapid.Stream` 2.10. `foldChunks` has none of them.

* `take(n)` waits for one more element, which a live source may never send.
* A stream made with `take` gives its elements only the first time it runs.
* `takeWhile` after `flatMap` ends the inner stream only.
* `flatMap` leaves an inner source open when the stream stops early.
* A canceled `parForeach` lets its workers finish the current chunk. On Java 17 it reads the source to its end, so do not
  give it an endless one there.
