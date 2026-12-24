package runtime4s.streams

import java.util.concurrent.atomic.AtomicBoolean

import runtime4s.{AsyncEffect, ExitCase}

private[runtime4s] final class ChunkSource[F[*], R, A](
    resource: R,
    release: (R, ExitCase) => F[Unit],
    pull: R => F[Option[IndexedSeq[A]]],
)(using F: AsyncEffect[F]):
  private val closed = AtomicBoolean(false)

  @volatile private var pulling = false

  val next: F[Option[IndexedSeq[A]]] =
    F.flatMap(F.attempt(pulled)) { outcome =>
      pulling = false
      outcome match
        case Right(None) => closing(F.pure(None))
        case Right(some) => F.pure(some)
        case Left(error) => closing(F.raiseError(error))
    }

  def close(exitCase: ExitCase): F[Unit] =
    F.suspend(if closed.compareAndSet(false, true) then release(resource, exitCase) else F.unit)

  def abandon: F[Unit] = F.suspend(close(if pulling then ExitCase.Canceled else ExitCase.Succeeded))

  private def pulled: F[Option[IndexedSeq[A]]] =
    F.suspend {
      pulling = true
      pull(resource)
    }

  private def closing(last: F[Option[IndexedSeq[A]]]): F[Option[IndexedSeq[A]]] =
    F.guaranteeCase(last)(close)
