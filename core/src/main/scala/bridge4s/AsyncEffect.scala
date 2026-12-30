package bridge4s

import java.util.concurrent.{CompletableFuture, TimeoutException}

import scala.annotation.implicitNotFound
import scala.concurrent.duration.FiniteDuration

@implicitNotFound(
  "No bridge4s.AsyncEffect[${F}]. Import the instances of the runtime you use: bridge4s.CatsInstances.given (any F with cats.effect.Async), " +
    "bridge4s.ZioInstances.given (zio.Task), bridge4s.KyoInstances.given (bridge4s.KIO), bridge4s.RapidInstances.given (rapid.Task) or " +
    "bridge4s.OxInstances.given (bridge4s.Direct)."
)
trait AsyncEffect[F[*]] extends Effect[F]:
  def sleep(duration: FiniteDuration): F[Unit]
  def fromCompletableFuture[A](future: => CompletableFuture[A]): F[A]
  def race[A, B](first: F[A], second: F[B]): F[Either[A, B]]
  def start[A](fa: F[A]): F[Fiber[F, A]]
  def uncancelable[A](fa: F[A]): F[A]
  def interruptible[A](body: => A): F[A]

  def startDetached[A](fa: F[A]): F[Fiber[F, A]] = start(fa)

  def blocking[A](body: => A): F[A] = uncancelable(interruptible(body))

  def timeout[A](fa: F[A], limit: FiniteDuration): F[A] =
    timeoutTo(fa, limit)(raiseError(TimeoutException(s"not finished in $limit")))

  def timeoutTo[A](fa: F[A], limit: FiniteDuration)(fallback: => F[A]): F[A] =
    flatMap(race(fa, sleep(limit))) {
      case Left(value) => pure(value)
      case Right(())   => fallback
    }

object AsyncEffect:
  inline def apply[F[*]](using F: AsyncEffect[F]): F.type = F
