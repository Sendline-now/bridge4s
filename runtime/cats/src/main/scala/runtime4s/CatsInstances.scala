package runtime4s

import java.time.Instant
import java.util.concurrent.{CancellationException, CompletableFuture}

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.{Async, Outcome, Sync}

import runtime4s.internal.FutureFailure

private sealed class SyncEffect[F[*]](using F: Sync[F]) extends Effect[F]:
  def pure[A](a: A): F[A]                                                = F.pure(a)
  def delay[A](a: => A): F[A]                                            = F.delay(a)
  def map[A, B](fa: F[A])(f: A => B): F[B]                               = F.map(fa)(f)
  def flatMap[A, B](fa: F[A])(f: A => F[B]): F[B]                        = F.flatMap(fa)(f)
  def raiseError[A](error: Throwable): F[A]                              = F.raiseError(error)
  def handleErrorWith[A](fa: F[A])(f: Throwable => F[A]): F[A]           = F.handleErrorWith(fa)(f)
  override def suspend[A](fa: => F[A]): F[A]                             = F.defer(fa)
  override def attempt[A](fa: F[A]): F[Either[Throwable, A]]             = F.attempt(fa)
  override def monotonic: F[FiniteDuration]                              = F.monotonic
  override def realTime: F[Instant]                                      = F.realTimeInstant
  override def tailRecM[A, B](initial: A)(f: A => F[Either[A, B]]): F[B] = F.defer(F.tailRecM(initial)(f))

  def guaranteeCase[A](fa: F[A])(finalizer: ExitCase => F[Unit]): F[A] =
    F.guaranteeCase(fa)(outcome => runFinalizer(SyncEffect.exitCaseOf(outcome), finalizer))

  def bracketCase[A, B](acquire: F[A])(use: A => F[B])(release: (A, ExitCase) => F[Unit]): F[B] =
    F.bracketCase(acquire)(use) { (a, outcome) =>
      runFinalizer(SyncEffect.exitCaseOf(outcome), exitCase => release(a, exitCase))
    }

private object SyncEffect:

  def exitCaseOf[F[*], A](outcome: Outcome[F, Throwable, A]): ExitCase =
    outcome match
      case Outcome.Succeeded(_)   => ExitCase.Succeeded
      case Outcome.Errored(error) => ExitCase.Errored(error)
      case Outcome.Canceled()     => ExitCase.Canceled

private final class CatsAsyncEffect[F[*]](using F: Async[F]) extends SyncEffect[F], AsyncEffect[F]:
  def sleep(duration: FiniteDuration): F[Unit]               = F.sleep(duration)
  def race[A, B](first: F[A], second: F[B]): F[Either[A, B]] = F.race(first, second)
  def uncancelable[A](fa: F[A]): F[A]                        = F.uncancelable(_ => fa)
  def interruptible[A](body: => A): F[A]                     = F.interruptibleMany(body)
  override def blocking[A](body: => A): F[A]                 = F.blocking(body)

  def fromCompletableFuture[A](future: => CompletableFuture[A]): F[A] =
    F.adaptError(F.fromCompletableFuture(F.delay(future)))(FutureFailure.cause(_))

  def start[A](fa: F[A]): F[Fiber[F, A]] =
    F.map(F.start(fa)) { fiber =>
      new Fiber[F, A]:
        def cancel: F[Unit] = fiber.cancel
        def join: F[A]      =
          F.flatMap(fiber.join) {
            case Outcome.Succeeded(value) => value
            case Outcome.Errored(error)   => F.raiseError(error)
            case Outcome.Canceled()       => F.raiseError(CancellationException("the fiber was canceled"))
          }
    }

trait CatsSyncInstances:
  given syncEffect: [F[*]] => (F: Sync[F]) => Effect[F] = SyncEffect[F]

trait CatsInstances extends CatsSyncInstances:
  given asyncEffect: [F[*]] => (F: Async[F]) => AsyncEffect[F] = CatsAsyncEffect[F]

object CatsInstances extends CatsInstances
