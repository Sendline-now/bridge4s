package runtime4s

import java.time.Instant
import java.util.concurrent.{CancellationException, CompletableFuture, TimeUnit}

import scala.util.control.NonFatal
import scala.concurrent.duration.FiniteDuration

import zio.{Cause, Clock, Duration, Exit, Promise, Task, ZIO}

trait ZioInstances:
  given taskEffect: AsyncEffect[Task] = ZioEffect

object ZioInstances extends ZioInstances

private[runtime4s] object ZioEffect extends AsyncEffect[Task]:
  def pure[A](a: A): Task[A]                                                    = Exit.succeed(a)
  def delay[A](a: => A): Task[A]                                                = ZIO.attempt(a)
  def map[A, B](fa: Task[A])(f: A => B): Task[B]                                = deferred(fa).flatMap(a => failing(Exit.succeed(f(a))))
  def flatMap[A, B](fa: Task[A])(f: A => Task[B]): Task[B]                      = deferred(fa).flatMap(a => failing(f(a)))
  def raiseError[A](error: Throwable): Task[A]                                  = ZIO.fail(error)
  override def suspend[A](fa: => Task[A]): Task[A]                              = ZIO.suspend(fa)
  override def monotonic: Task[FiniteDuration]                                  = Clock.nanoTime.map(FiniteDuration(_, TimeUnit.NANOSECONDS))
  override def realTime: Task[Instant]                                          = Clock.instant
  override def attemptAll[A](fa: Task[A]): Task[Either[Throwable, A]]           = recovering(fa.map(Right(_)), errorOf)(error => Exit.succeed(Left(error)))
  def handleErrorWith[A](fa: Task[A])(f: Throwable => Task[A]): Task[A]         = recovering(fa, failureOf)(f)
  def sleep(duration: FiniteDuration): Task[Unit]                               = ZIO.sleep(Duration.fromScala(duration))
  def uncancelable[A](fa: Task[A]): Task[A]                                     = ZIO.uninterruptible(fa)
  def interruptible[A](body: => A): Task[A]                                     = ZIO.attemptBlockingInterrupt(body)
  override def blocking[A](body: => A): Task[A]                                 = ZIO.attemptBlocking(body)
  def guaranteeCase[A](fa: Task[A])(finalizer: ExitCase => Task[Unit]): Task[A] =
    ZIO.uninterruptibleMask(restore => finalized(restore(fa))(finalizer))

  def bracketCase[A, B](acquire: Task[A])(use: A => Task[B])(release: (A, ExitCase) => Task[Unit]): Task[B] =
    ZIO.uninterruptibleMask { restore =>
      acquire.flatMap(a => finalized(restore(failing(use(a))))(exitCase => release(a, exitCase)))
    }

  def race[A, B](first: Task[A], second: Task[B]): Task[Either[A, B]] =
    ZIO.transplant { graft =>
      ZIO.uninterruptibleMask { restore =>
        for
          firstEnded <- Promise.make[Nothing, Boolean]
          one        <- graft(ZIO.interruptible(first)).onExit(_ => firstEnded.succeed(true)).forkDaemon
          other      <- graft(ZIO.interruptible(second)).onExit(_ => firstEnded.succeed(false)).forkDaemon
          winner     <- restore(firstEnded.await).exit
          _          <- one.interruptFork *> other.interruptFork *> one.await *> other.await
          isFirst    <- winner
          result     <- if isFirst then resultOf(one).map(Left(_)) else resultOf(other).map(Right(_))
        yield result
      }
    }

  def fromCompletableFuture[A](future: => CompletableFuture[A]): Task[A] =
    ZIO.uninterruptibleMask { restore =>
      ZIO.attempt(future).flatMap { started =>
        restore(ZIO.async[Any, Throwable, A] { callback =>
          started.whenComplete { (value, error) =>
            callback(Option(error).fold(Exit.succeed(value))(failed => Exit.fail(FutureFailure.cause(failed))))
          }: Unit
        }).onInterrupt(ZIO.succeed(started.cancel(true)))
      }
    }

  def start[A](fa: Task[A]): Task[Fiber[Task, A]] =
    ZIO.interruptible(fa).forkDaemon.map { fiber =>
      new Fiber[Task, A]:
        def cancel: Task[Unit] = fiber.interrupt.unit
        def join: Task[A]      =
          fiber.await.flatMap {
            case Exit.Failure(cause) if errorOf(cause).isEmpty => ZIO.fail(CancellationException("the fiber was canceled"))
            case exit                                          => fiber.inheritAll *> exit
          }
    }

  def exitCaseOf(exit: Exit[Any, Any]): ExitCase =
    exit match
      case Exit.Success(_)     => ExitCase.Succeeded
      case Exit.Failure(cause) =>
        errorOf(cause) match
          case Some(error) => ExitCase.Errored(error)
          case None        => ExitCase.Canceled

  private def resultOf[A](fiber: zio.Fiber[Throwable, A]): Task[A] = fiber.await.flatMap(exit => fiber.inheritAll *> exit)

  private def deferred[A](fa: Task[A]): Task[A] =
    fa match
      case _: Exit[?, ?] => ZIO.suspendSucceed(fa)
      case _             => fa

  private inline def failing[A](inline task: Task[A]): Task[A] =
    try task
    catch case NonFatal(error) => Exit.fail(error)

  private def failureOf(cause: Cause[Any]): Option[Throwable] =
    if cause.defects.isEmpty
    then cause.failureOption.collect { case error: Throwable => error }
    else None

  private def errorOf(cause: Cause[Any]): Option[Throwable] =
    cause.failureOption.collect { case error: Throwable => error }.orElse(cause.dieOption)

  private def recovering[A](fa: Task[A], seen: Cause[Throwable] => Option[Throwable])(f: Throwable => Task[A]): Task[A] =
    fa.catchAllCause { cause =>
      seen(cause) match
        case Some(error) => failing(f(error))
        case None        => ZIO.refailCause(cause)
    }

  private def finalized[A](fa: Task[A])(finalizer: ExitCase => Task[Unit]): Task[A] =
    fa.exit.flatMap { exit =>
      runZioFinalizer(exitCaseOf(exit), finalizer).foldCauseZIO(
        finalizerCause => if exit.isSuccess then ZIO.refailCause(finalizerCause) else exit,
        _ => exit,
      )
    }

  private def runZioFinalizer(exitCase: ExitCase, finalizer: ExitCase => Task[Unit]): Task[Unit] =
    ZIO.suspend(finalizer(exitCase)).catchAllCause { cause =>
      exitCase match
        case ExitCase.Succeeded         => ZIO.refailCause(cause)
        case ExitCase.Canceled          => ZIO.unit
        case ExitCase.Errored(original) =>
          errorOf(cause) match
            case Some(finalizerError) if original ne finalizerError => ZIO.succeed(original.addSuppressed(finalizerError))
            case _                                                  => ZIO.unit
    }
