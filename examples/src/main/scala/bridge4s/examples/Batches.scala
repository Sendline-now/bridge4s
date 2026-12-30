package bridge4s.examples

import bridge4s.Effect
import bridge4s.streams.{StreamBridge, Streamable}

final class Batches[F[*], S[*]](size: Int)(using F: Effect[F], streams: StreamBridge[F, S]):
  def write[A](rows: S[A])(insert: IndexedSeq[A] => F[Unit])(using Streamable[S, A]): F[Int] =
    streams.foldChunks(rows, size, initial = 0)((written, batch) => F.map(insert(batch))(_ => written + batch.size))
