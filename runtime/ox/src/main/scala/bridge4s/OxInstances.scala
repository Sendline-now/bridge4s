package bridge4s

import java.util.concurrent.locks.LockSupport
import java.util.concurrent.{CancellationException, CompletableFuture, CountDownLatch, ExecutionException}

import scala.annotation.tailrec
import scala.util.control.{ControlThrowable, NonFatal}
import scala.concurrent.duration.{Duration, FiniteDuration}

import ox.flow.Flow
import ox.{Ox, checkInterrupt, forkCancellable, forkUnsupervised, raceResult, supervised, unsupervised}

import bridge4s.streams.{StreamBridge, Streamable}
import bridge4s.internal.{AnyStreamable, ChunkFold, FutureFailure, TimeSlice}

type Direct[A]     = Ox ?=> A
type DirectFlow[A] = Ox ?=> Flow[A]

trait OxInstances:
  given directEffect: AsyncEffect[Direct]                = OxEffect
  given flowStreamable: [A] => Streamable[DirectFlow, A] = AnyStreamable[DirectFlow, A]
  given flowBridge: StreamBridge[Direct, DirectFlow]     = OxStreamBridge

object OxInstances extends OxInstances

private object OxEffect extends AsyncEffect[Direct]:
  def pure[A](a: A): Direct[A]                                              = a
  def delay[A](a: => A): Direct[A]                                          = a
  def map[A, B](fa: Direct[A])(f: A => B): Direct[B]                        = f(fa)
  def flatMap[A, B](fa: Direct[A])(f: A => Direct[B]): Direct[B]            = f(fa)
  def raiseError[A](error: Throwable): Direct[A]                            = throw error
  override def suspend[A](fa: => Direct[A]): Direct[A]                      = fa
  def sleep(duration: FiniteDuration): Direct[Unit]                         = ox.sleep(duration.max(Duration.Zero))
  def interruptible[A](body: => A): Direct[A]                               = body
  def race[A, B](first: Direct[A], second: Direct[B]): Direct[Either[A, B]] =
    raceResult[Either[A, B]](Left(first), Right(second))

  def uncancelable[A](fa: Direct[A]): Direct[A] =
    try shielded(fa)
    finally checkInterrupt()

  def handleErrorWith[A](fa: Direct[A])(f: Throwable => Direct[A]): Direct[A] =
    val outcome =
      try Right(fa)
      catch case NonFatal(error) => Left(error)
    outcome match
      case Right(value) => value
      case Left(error)  => f(error)

  def tailRecM[A, B](initial: A)(f: A => Direct[Either[A, B]]): Direct[B] =
    val slice = TimeSlice()

    @tailrec
    def loop(state: A): B =
      checkInterrupt()
      if slice.isOver() then LockSupport.parkNanos(1)
      (f(state): Either[A, B]) match
        case Left(next)   => loop(next)
        case Right(value) => value
    loop(initial)

  def fromCompletableFuture[A](future: => CompletableFuture[A]): Direct[A] =
    val started = future
    try started.get()
    catch
      case interrupted: InterruptedException                    =>
        started.cancel(true): Unit
        throw interrupted
      case failed: (ExecutionException | CancellationException) => throw FutureFailure.whileWaiting(failed)

  def guaranteeCase[A](fa: Direct[A])(finalizer: ExitCase => Direct[Unit]): Direct[A] =
    val result =
      try fa
      catch
        case error: Throwable =>
          uncancelable(runFinalizer(exitCaseOf(error), finalizer))
          throw error
    uncancelable(runFinalizer(ExitCase.Succeeded, finalizer))
    result

  override def onError[A](fa: Direct[A])(f: Throwable => Direct[Unit]): Direct[A] =
    try fa
    catch
      case error: Throwable =>
        exitCaseOf(error) match
          case errored: ExitCase.Errored              => uncancelable(runFinalizer(errored, _ => f(error)))
          case ExitCase.Succeeded | ExitCase.Canceled => ()
        throw error

  def bracketCase[A, B](acquire: Direct[A])(use: A => Direct[B])(release: (A, ExitCase) => Direct[Unit]): Direct[B] =
    val resource = shielded(acquire)
    guaranteeCase[B] {
      checkInterrupt()
      use(resource)
    }(exitCase => release(resource, exitCase))

  def start[A](fa: Direct[A]): Direct[Fiber[Direct, A]] =
    val fork = forkCancellable(fa)
    fiber(fork.joinEither())(fork.cancelNow())

  override def startDetached[A](fa: Direct[A]): Direct[Fiber[Direct, A]] =
    val leaving = CountDownLatch(1)
    val ended   = CompletableFuture[Either[Throwable, A]]()

    def inScopeOfItsOwn(): Either[Throwable, A] =
      supervised {
        val fork = forkCancellable {
          try fa
          finally leaving.countDown()
        }
        leaving.await()
        fork.cancelNow()
        fork.joinEither()
      }

    Thread.startVirtualThread { () =>
      val outcome =
        try inScopeOfItsOwn()
        catch case error: Throwable => Left(error)
      ended.complete(outcome): Unit
    }: Unit
    fiber(ended.get())(leaving.countDown())
  end startDetached

  private def fiber[A](outcome: => Either[Throwable, A])(leave: => Unit): Fiber[Direct, A] =
    new Fiber[Direct, A]:
      def join: Direct[A]      =
        outcome match
          case Right(value)                  => value
          case Left(_: InterruptedException) => throw CancellationException("the fiber was canceled")
          case Left(error)                   => throw error
      def cancel: Direct[Unit] =
        leave
        outcome: Unit

  def exitCaseOf(error: Throwable): ExitCase =
    error match
      case _: InterruptedException => ExitCase.Canceled
      case _                       => ExitCase.Errored(error)

  private def shielded[A](body: => A): A =
    var interrupted = Thread.interrupted()
    var outcome     = Option.empty[Either[Throwable, A]]

    def throughInterrupts(waiting: => Unit): Unit =
      try waiting
      catch case _: InterruptedException => interrupted = true

    throughInterrupts {
      unsupervised {
        val fork = forkUnsupervised(body)
        while outcome.isEmpty do throughInterrupts { outcome = Some(fork.joinEither()) }
      }
    }
    if interrupted then Thread.currentThread().interrupt()
    outcome.fold(throw IllegalStateException("the shielded block did not run"))(_.fold(throw _, identity))
  end shielded

private object OxStreamBridge extends StreamBridge[Direct, DirectFlow]:

  def unfoldChunks[R, A](
      acquire: Direct[R]
  )(release: (R, ExitCase) => Direct[Unit])(pull: R => Direct[Option[IndexedSeq[A]]])(using Streamable[DirectFlow, A]): DirectFlow[A] =
    Flow.usingEmit { emit =>
      OxEffect.bracketCase[R, Unit](acquire) { resource =>
        OxEffect.tailRecM[Unit, Unit](()) { _ =>
          (pull(resource): Option[IndexedSeq[A]]) match
            case Some(chunk) =>
              chunk.foreach(emit(_))
              Left(())
            case None        => Right(())
        }
      } { (resource, exitCase) =>
        exitCase match
          case ExitCase.Errored(_: ControlThrowable) => release(resource, ExitCase.Succeeded)
          case _                                     => release(resource, exitCase)
      }
    }

  def foldChunks[A, B](elements: DirectFlow[A], chunkSize: Int, initial: B)(
      step: (B, IndexedSeq[A]) => Direct[B]
  )(using Streamable[DirectFlow, A]): Direct[B] =
    ChunkFold.checkSize(chunkSize)
    elements.grouped(chunkSize).runFold(initial)((done, chunk) => step(done, chunk.toIndexedSeq))
