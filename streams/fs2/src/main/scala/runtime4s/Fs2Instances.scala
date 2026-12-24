package runtime4s

import scala.annotation.unused

import fs2.{Chunk, Stream}
import cats.effect.kernel.{Async, Resource}

import runtime4s.streams.{StreamBridge, Streamable}

type Fs2Stream[F[*]] = [A] =>> Stream[F, A]

trait Fs2Instances extends CatsInstances:
  given fs2Streamable: [F[*], A] => Streamable[Fs2Stream[F], A]                     = Streamable.instance
  given fs2Bridge: [F[*]] => (@unused F: Async[F]) => StreamBridge[F, Fs2Stream[F]] = Fs2StreamBridge[F]

object Fs2Instances extends Fs2Instances

private final class Fs2StreamBridge[F[*]: Async] extends StreamBridge[F, Fs2Stream[F]]:

  def unfoldChunks[R, A](
      acquire: F[R]
  )(release: (R, ExitCase) => F[Unit])(pull: R => F[Option[IndexedSeq[A]]])(using Streamable[Fs2Stream[F], A]): Stream[F, A] =
    Stream
      .bracketCase(acquire)((resource, exitCase) => release(resource, Fs2StreamBridge.exitCaseOf(exitCase)))
      .flatMap(resource => Stream.repeatEval(pull(resource)).unNoneTerminate.flatMap(chunk => Stream.chunk(Chunk.from(chunk))))

  def foldChunks[A, B](elements: Stream[F, A], chunkSize: Int, initial: B)(step: (B, IndexedSeq[A]) => F[B])(using Streamable[Fs2Stream[F], A]): F[B] =
    elements.chunkN(chunkSize).evalScan(initial)((done, chunk) => step(done, chunk.toVector)).compile.lastOrError

private object Fs2StreamBridge:

  def exitCaseOf(exitCase: Resource.ExitCase): ExitCase =
    exitCase match
      case Resource.ExitCase.Succeeded      => ExitCase.Succeeded
      case Resource.ExitCase.Errored(error) => ExitCase.Errored(error)
      case Resource.ExitCase.Canceled       => ExitCase.Canceled
