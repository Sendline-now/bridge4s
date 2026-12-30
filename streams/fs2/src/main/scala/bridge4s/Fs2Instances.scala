package bridge4s

import scala.annotation.unused

import fs2.{Chunk, Stream}
import cats.effect.kernel.{Async, Resource}

import bridge4s.streams.{StreamBridge, Streamable}
import bridge4s.internal.{AnyStreamable, ChunkFold, ChunkSource}

type CatsStream[F[*]] = [A] =>> Stream[F, A]

trait Fs2Instances extends CatsInstances:
  given fs2Streamable: [F[*], A] => Streamable[CatsStream[F], A]                     = AnyStreamable[CatsStream[F], A]
  given fs2Bridge: [F[*]] => (@unused F: Async[F]) => StreamBridge[F, CatsStream[F]] = Fs2StreamBridge[F]

object Fs2Instances extends Fs2Instances

private final class Fs2StreamBridge[F[*]](using F: Async[F]) extends StreamBridge[F, CatsStream[F]]:
  private given AsyncEffect[F] = CatsInstances.asyncEffect

  def unfoldChunks[R, A](
      acquire: F[R]
  )(release: (R, ExitCase) => F[Unit])(pull: R => F[Option[IndexedSeq[A]]])(using Streamable[CatsStream[F], A]): Stream[F, A] =
    Stream
      .bracketCase(F.map(acquire)(ChunkSource(_, release, pull)))((source, exitCase) => source.close(Fs2StreamBridge.exitCaseOf(exitCase)))
      .flatMap(source => Stream.unfoldChunkEval(())(_ => F.map(source.next)(_.map(chunk => (Chunk.from(chunk), ())))))

  def foldChunks[A, B](elements: Stream[F, A], chunkSize: Int, initial: B)(step: (B, IndexedSeq[A]) => F[B])(using Streamable[CatsStream[F], A]): F[B] =
    F.defer {
      ChunkFold.checkSize(chunkSize)
      elements.chunkN(chunkSize).evalScan(initial)((done, chunk) => step(done, chunk.toVector)).compile.lastOrError
    }

private object Fs2StreamBridge:

  def exitCaseOf(exitCase: Resource.ExitCase): ExitCase =
    exitCase match
      case Resource.ExitCase.Succeeded      => ExitCase.Succeeded
      case Resource.ExitCase.Errored(error) => ExitCase.Errored(error)
      case Resource.ExitCase.Canceled       => ExitCase.Canceled
