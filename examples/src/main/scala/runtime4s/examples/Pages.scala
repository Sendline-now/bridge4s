package runtime4s.examples

import java.util.concurrent.atomic.AtomicInteger

import runtime4s.Effect
import runtime4s.streams.{StreamBridge, Streamable}

final class Pages[F[*], S[*]](using F: Effect[F], streams: StreamBridge[F, S]):
  def rows[A](load: Int => F[Vector[A]])(using Streamable[S, A]): S[A] =
    streams.unfoldChunks(F.delay(AtomicInteger(0)))((_, _) => F.unit) { page =>
      F.map(F.suspend(load(page.getAndIncrement())))(rows => Option.when(rows.nonEmpty)(rows))
    }
