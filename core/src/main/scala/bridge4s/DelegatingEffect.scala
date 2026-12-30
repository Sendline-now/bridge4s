package bridge4s

import java.time.Instant
import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.FiniteDuration

open class DelegatingEffect[F[*]](underlying: AsyncEffect[F]) extends AsyncEffect[F]:
  def pure[A](a: A): F[A]                                             = underlying.pure(a)
  def delay[A](a: => A): F[A]                                         = underlying.delay(a)
  def map[A, B](fa: F[A])(f: A => B): F[B]                            = underlying.map(fa)(f)
  def flatMap[A, B](fa: F[A])(f: A => F[B]): F[B]                     = underlying.flatMap(fa)(f)
  def raiseError[A](error: Throwable): F[A]                           = underlying.raiseError(error)
  def handleErrorWith[A](fa: F[A])(f: Throwable => F[A]): F[A]        = underlying.handleErrorWith(fa)(f)
  def sleep(duration: FiniteDuration): F[Unit]                        = underlying.sleep(duration)
  def fromCompletableFuture[A](future: => CompletableFuture[A]): F[A] = underlying.fromCompletableFuture(future)
  def race[A, B](first: F[A], second: F[B]): F[Either[A, B]]          = underlying.race(first, second)
  def start[A](fa: F[A]): F[Fiber[F, A]]                              = underlying.start(fa)
  def uncancelable[A](fa: F[A]): F[A]                                 = underlying.uncancelable(fa)
  def interruptible[A](body: => A): F[A]                              = underlying.interruptible(body)
  override def startDetached[A](fa: F[A]): F[Fiber[F, A]]             = underlying.startDetached(fa)
  override def blocking[A](body: => A): F[A]                          = underlying.blocking(body)

  def guaranteeCase[A](fa: F[A])(finalizer: ExitCase => F[Unit]): F[A] = underlying.guaranteeCase(fa)(finalizer)

  def bracketCase[A, B](acquire: F[A])(use: A => F[B])(release: (A, ExitCase) => F[Unit]): F[B] =
    underlying.bracketCase(acquire)(use)(release)

  def tailRecM[A, B](initial: A)(f: A => F[Either[A, B]]): F[B] = underlying.tailRecM(initial)(f)

  override def suspend[A](fa: => F[A]): F[A]                    = underlying.suspend(fa)
  override def attempt[A](fa: F[A]): F[Either[Throwable, A]]    = underlying.attempt(fa)
  override def attemptAll[A](fa: F[A]): F[Either[Throwable, A]] = underlying.attemptAll(fa)
  override def monotonic: F[FiniteDuration]                     = underlying.monotonic
  override def realTime: F[Instant]                             = underlying.realTime
