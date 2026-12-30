package bridge4s

import java.time.Instant
import java.util.concurrent.TimeUnit

import scala.annotation.implicitNotFound
import scala.concurrent.duration.FiniteDuration

@implicitNotFound(
  "No bridge4s.Effect[${F}]. Import the instances of the runtime you use: bridge4s.CatsInstances.given (any F with cats.effect.Sync or Async), " +
    "bridge4s.ZioInstances.given (zio.Task), bridge4s.KyoInstances.given (bridge4s.KIO), bridge4s.RapidInstances.given (rapid.Task) or " +
    "bridge4s.OxInstances.given (bridge4s.Direct)."
)
trait Effect[F[*]]:
  def pure[A](a: A): F[A]
  def delay[A](a: => A): F[A]
  def map[A, B](fa: F[A])(f: A => B): F[B]
  def flatMap[A, B](fa: F[A])(f: A => F[B]): F[B]
  def raiseError[A](error: Throwable): F[A]
  def handleErrorWith[A](fa: F[A])(f: Throwable => F[A]): F[A]
  def guaranteeCase[A](fa: F[A])(finalizer: ExitCase => F[Unit]): F[A]
  def bracketCase[A, B](acquire: F[A])(use: A => F[B])(release: (A, ExitCase) => F[Unit]): F[B]
  def tailRecM[A, B](initial: A)(f: A => F[Either[A, B]]): F[B]

  def suspend[A](fa: => F[A]): F[A]                    = flatMap(delay(()))(_ => fa)
  def attempt[A](fa: F[A]): F[Either[Throwable, A]]    =
    handleErrorWith(map(fa)(a => Right(a): Either[Throwable, A]))(error => pure(Left(error)))
  def attemptAll[A](fa: F[A]): F[Either[Throwable, A]] = attempt(fa)
  def monotonic: F[FiniteDuration]                     = delay(FiniteDuration(System.nanoTime(), TimeUnit.NANOSECONDS))
  def realTime: F[Instant]                             = delay(Instant.now())

  def unit: F[Unit]                                                             = pure(())
  def void[A](fa: F[A]): F[Unit]                                                = map(fa)(_ => ())
  def forever[A](fa: F[A]): F[Nothing]                                          = tailRecM[Unit, Nothing](())(_ => map(fa)(_ => Left(())))
  def whenA(condition: Boolean)(action: => F[Unit]): F[Unit]                    = if condition then suspend(action) else unit
  def fromEither[A](either: Either[Throwable, A]): F[A]                         = either.fold(raiseError, pure)
  def guarantee[A](fa: F[A])(finalizer: F[Unit]): F[A]                          = guaranteeCase(fa)(_ => finalizer)
  def bracket[A, B](acquire: F[A])(use: A => F[B])(release: A => F[Unit]): F[B] =
    bracketCase(acquire)(use)((a, _) => release(a))

  def recoverWith[A](fa: F[A])(f: PartialFunction[Throwable, F[A]]): F[A] =
    handleErrorWith(fa)(error => f.applyOrElse(error, raiseError))

  def onError[A](fa: F[A])(f: Throwable => F[Unit]): F[A] =
    guaranteeCase(fa) {
      case ExitCase.Errored(error)                => f(error)
      case ExitCase.Succeeded | ExitCase.Canceled => unit
    }

  def foreach[A](values: Iterable[A])(f: A => F[Unit]): F[Unit] =
    suspend {
      val remaining = values.iterator
      tailRecM(()) { _ =>
        if remaining.hasNext
        then map(f(remaining.next()))(_ => Left(()))
        else pure(Right(()))
      }
    }

  protected final def runFinalizer(exitCase: ExitCase, finalizer: ExitCase => F[Unit]): F[Unit] =
    handleErrorWith(suspend(finalizer(exitCase))) { finalizerError =>
      exitCase match
        case ExitCase.Succeeded         => raiseError(finalizerError)
        case ExitCase.Canceled          => unit
        case ExitCase.Errored(original) =>
          if original ne finalizerError
          then delay(original.addSuppressed(finalizerError))
          else unit
    }

object Effect:
  inline def apply[F[*]](using F: Effect[F]): F.type = F
