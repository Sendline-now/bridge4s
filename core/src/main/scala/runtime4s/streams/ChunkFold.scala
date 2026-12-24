package runtime4s.streams

import runtime4s.Effect

private[runtime4s] final class ChunkFold[F[*], A, B](chunkSize: Int, initial: B)(step: (B, IndexedSeq[A]) => F[B])(using F: Effect[F]):
  ChunkFold.checkSize(chunkSize)

  private var done    = initial
  private var waiting = Vector.empty[A]

  def add(chunk: IndexedSeq[A]): F[Unit] =
    F.suspend {
      val ready = if waiting.isEmpty then chunk else waiting ++ chunk
      F.tailRecM(0) { from =>
        val until = from + chunkSize
        if until > ready.size
        then
          waiting = ready.drop(from).toVector
          F.pure(Right(()))
        else F.map(stepping(ready.slice(from, until)))(_ => Left(until))
      }
    }

  def finish: F[B] =
    F.suspend {
      if waiting.isEmpty
      then F.pure(done)
      else F.map(stepping(waiting))(_ => done)
    }

  private def stepping(chunk: IndexedSeq[A]): F[Unit] = F.map(step(done, chunk))(next => done = next)

private[runtime4s] object ChunkFold:

  def checkSize(chunkSize: Int): Unit =
    if chunkSize < 1 then throw IllegalArgumentException(s"a chunk size must be at least 1, not $chunkSize")
