package bridge4s.examples

import java.io.IOException

import scala.concurrent.duration.FiniteDuration

import bridge4s.AsyncEffect

final class Replicas[F[*], A](primary: F[A], replica: F[A], limit: FiniteDuration)(using F: AsyncEffect[F]):
  def read: F[A] =
    F.recoverWith(F.timeoutTo(primary, limit)(replica)) { case _: IOException => replica }
