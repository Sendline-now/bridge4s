package runtime4s.streams

import scala.annotation.implicitNotFound

import runtime4s.ExitCase

@implicitNotFound(
  "No runtime4s.streams.StreamBridge[${F}, ${S}]. Import the instances of the stream you use: runtime4s.Fs2Instances.given, " +
    "runtime4s.ZioStreamsInstances.given, runtime4s.KyoInstances.given, runtime4s.RapidInstances.given or runtime4s.OxInstances.given."
)
trait StreamBridge[F[*], S[*]]:
  def unfoldChunks[R, A](acquire: F[R])(release: (R, ExitCase) => F[Unit])(pull: R => F[Option[IndexedSeq[A]]])(using Streamable[S, A]): S[A]
  def foldChunks[A, B](elements: S[A], chunkSize: Int, initial: B)(step: (B, IndexedSeq[A]) => F[B])(using Streamable[S, A]): F[B]

object StreamBridge:
  inline def apply[F[*], S[*]](using B: StreamBridge[F, S]): B.type = B
