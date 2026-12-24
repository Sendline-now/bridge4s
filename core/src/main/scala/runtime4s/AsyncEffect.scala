package runtime4s

import java.util.concurrent.CompletableFuture

import scala.annotation.implicitNotFound
import scala.concurrent.duration.FiniteDuration

@implicitNotFound(
  "No runtime4s.AsyncEffect[${F}]. Import the instances of the runtime you use: runtime4s.CatsInstances.given (any F with cats.effect.Async), " +
    "runtime4s.ZioInstances.given (zio.Task), runtime4s.KyoInstances.given (runtime4s.KIO), runtime4s.RapidInstances.given (rapid.Task) or " +
    "runtime4s.OxInstances.given (runtime4s.Direct)."
)
trait AsyncEffect[F[*]] extends Effect[F]:
  def sleep(duration: FiniteDuration): F[Unit]
  def fromCompletableFuture[A](future: => CompletableFuture[A]): F[A]
  def race[A, B](first: F[A], second: F[B]): F[Either[A, B]]
  def start[A](fa: F[A]): F[Fiber[F, A]]
  def uncancelable[A](fa: F[A]): F[A]
  def interruptible[A](body: => A): F[A]

  def blocking[A](body: => A): F[A] = uncancelable(interruptible(body))

object AsyncEffect:
  inline def apply[F[*]](using F: AsyncEffect[F]): F.type = F
