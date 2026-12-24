package runtime4s.examples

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
