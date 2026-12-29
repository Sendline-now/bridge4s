package bridge4s.streams

import scala.annotation.implicitNotFound

import bridge4s.ExitCase

@implicitNotFound(
  "No bridge4s.streams.StreamBridge[${F}, ${S}]. Import the instances of the stream you use: bridge4s.Fs2Instances.given, " +
    "bridge4s.ZioStreamsInstances.given, bridge4s.KyoInstances.given, bridge4s.RapidInstances.given or bridge4s.OxInstances.given."
)
trait StreamBridge[F[*], S[*]]:
  def unfoldChunks[R, A](acquire: F[R])(release: (R, ExitCase) => F[Unit])(pull: R => F[Option[IndexedSeq[A]]])(using Streamable[S, A]): S[A]
  def foldChunks[A, B](elements: S[A], chunkSize: Int, initial: B)(step: (B, IndexedSeq[A]) => F[B])(using Streamable[S, A]): F[B]

object StreamBridge:
  inline def apply[F[*], S[*]](using B: StreamBridge[F, S]): B.type = B
