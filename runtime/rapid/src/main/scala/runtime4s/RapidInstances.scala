package runtime4s

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{CancellationException, CompletableFuture, CountDownLatch, ExecutionException, TimeUnit, TimeoutException}

import scala.annotation.tailrec
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}
import scala.concurrent.duration.{Duration, FiniteDuration}

import rapid.task.{Pure, Taskable, UnitTask}
import rapid.{Pull, Step, Stream, Task}

import runtime4s.streams.{StreamBridge, Streamable}
import runtime4s.internal.{AnyStreamable, ChunkFold, ChunkSource, FutureFailure, ThreadCall}

trait RapidInstances:
  given rapidEffect: AsyncEffect[Task]                = RapidEffect
  given rapidStreamable: [A] => Streamable[Stream, A] = AnyStreamable[Stream, A]
  given rapidBridge: StreamBridge[Task, Stream]       = RapidStreamBridge

object RapidInstances extends RapidInstances

private object RapidEffect extends AsyncEffect[Task]:
  private val VirtualThreadsSince: Int      = 21
  private val ShortestWait: FiniteDuration  = FiniteDuration(5, TimeUnit.MILLISECONDS)
  private val ShortestPause: FiniteDuration = FiniteDuration(1, TimeUnit.MILLISECONDS)
  private val LongestPause: FiniteDuration  = FiniteDuration(50, TimeUnit.MILLISECONDS)

  private val waitsOnThreads: Boolean = Runtime.version.feature >= VirtualThreadsSince

  def pure[A](a: A): Task[A]                               = Task.pure(a)
  def delay[A](a: => A): Task[A]                           = Task(a)
  def map[A, B](fa: Task[A])(f: A => B): Task[B]           = fa.map(f)
  def flatMap[A, B](fa: Task[A])(f: A => Task[B]): Task[B] = fa.flatMap(f)
  def raiseError[A](error: Throwable): Task[A]             = Task.error(error)
  override def suspend[A](fa: => Task[A]): Task[A]         = Task.defer(fa)
  def sleep(duration: FiniteDuration): Task[Unit]          = Task.sleep(duration)

  def handleErrorWith[A](fa: Task[A])(f: Throwable => Task[A]): Task[A] =
    fa.handleError {
      case interrupted: InterruptedException => Task.error(interrupted)
      case error                             => f(error)
    }

  def interruptible[A](body: => A): Task[A] =
    if waitsOnThreads then Task(body) else ThreadCall[Task, A](body)(using this)

  def fromCompletableFuture[A](future: => CompletableFuture[A]): Task[A] =
    if waitsOnThreads then Task(canceling(future)(_.get())) else Task.defer(polling(future))

  private def canceling[A, B](started: CompletableFuture[A])(wait: CompletableFuture[A] => B): B =
    try wait(started)
    catch
      case interrupted: InterruptedException                    =>
        started.cancel(true): Unit
        throw interrupted
      case failed: (ExecutionException | CancellationException) => throw FutureFailure.whileWaiting(failed)

  private def briefly[A](started: CompletableFuture[A]): Option[A] =
    try Some(started.get(ShortestWait.toNanos, TimeUnit.NANOSECONDS))
    catch case _: TimeoutException => None

  private def polling[A](started: CompletableFuture[A]): Task[A] =
    val waited = Task(canceling(started)(briefly)).flatMap {
      case Some(value) => Task.pure(value)
      case None        => interruptibly(started.isDone)(Task(canceling(started)(_.get())))
    }

    waited.handleError { error =>
      if error.isInstanceOf[InterruptedException] then started.cancel(true): Unit
      Task.error(error)
    }
  end polling

  def start[A](fa: Task[A]): Task[Fiber[Task, A]] =
    fa.start.map { fiber =>
      val done = AtomicBoolean(false)
      fiber.onComplete(_ => done.set(true))
      new Fiber[Task, A]:
        def cancel: Task[Unit] = uncancelable(ending(fiber))
        def join: Task[A]      =
          interruptibly(done.get)(waitFor(fiber)).map {
            case Success(value)                   => value
            case Failure(_: InterruptedException) => throw CancellationException("the fiber was canceled")
            case Failure(error)                   => throw error
          }
    }

  private def ending(fiber: rapid.Fiber[?]): Task[Unit] =
    def canceling(pause: FiniteDuration): Task[Unit] =
      fiber.cancel.flatMap { running =>
        if waitsOnThreads || !running
        then Task.unit
        else Task.sleep(pause).flatMap(_ => canceling(longer(pause)))
      }
    canceling(Duration.Zero).flatMap(_ => fiber.join.attempt.map(_ => ()))

  def race[A, B](first: Task[A], second: Task[B]): Task[Either[A, B]] =
    first.start.flatMap { one =>
      second.start.flatMap { other =>
        val settled = Task.completable[Either[A, B]]
        val done    = AtomicBoolean(false)

        def settle(outcome: Try[Either[A, B]]): Unit =
          settled.complete(outcome): Unit
          done.set(true)

        one.onComplete(outcome => settle(outcome.map(Left(_))))
        other.onComplete(outcome => settle(outcome.map(Right(_))))
        interruptibly(done.get)(settled).attempt.flatMap { outcome =>
          leaving(shielded(ending(one).flatMap(_ => ending(other))).map(_ => outcome.get))
        }
      }
    }

  override def tailRecM[A, B](initial: A)(f: A => Task[Either[A, B]]): Task[B] =
    Task.defer(if Thread.interrupted() then raiseCancellation.flatMap(_ => f(initial)) else f(initial)).flatMap {
      case Left(next)   => tailRecM(next)(f)
      case Right(value) => Task.pure(value)
    }

  private def raiseCancellation: Task[Unit] = if waitsOnThreads then Task.error(InterruptedException()) else Task.sleep(Duration.Zero)

  private def checkpoint: Task[Unit] =
    if waitsOnThreads then Task.defer(if Thread.interrupted() then raiseCancellation else Task.unit) else raiseCancellation

  private def leaving[A](region: Task[A]): Task[A] = region.attempt.flatMap(outcome => checkpoint.map(_ => outcome.get))

  def uncancelable[A](fa: Task[A]): Task[A] =
    fa match
      case _: (Pure[?] | UnitTask) => fa
      case _                       => leaving(shielded(fa))

  def shielded[A](fa: Task[A]): Task[A] =
    fa match
      case _: (Pure[?] | UnitTask) => fa
      case _                       =>
        fa.start.flatMap { fiber =>
          if waitsOnThreads
          then Task(awaitThroughInterrupts(fiber)).flatMap(_ => fiber.join)
          else
            val done = AtomicBoolean(false)
            fiber.onComplete(_ => done.set(true))
            joinThroughInterrupts(fiber, done, interrupted = false)
        }

  def guaranteeCase[A](fa: Task[A])(finalizer: ExitCase => Task[Unit]): Task[A] =
    fa.attempt.flatMap { outcome =>
      val exitCase = outcome match
        case Success(_)     => ExitCase.Succeeded
        case Failure(error) => exitCaseOf(error)
      finalizing(exitCase, finalizer) match
        case _: (Pure[?] | UnitTask) => Task(outcome.get)
        case finalizing              => leaving(shielded(runFinalizer(exitCase, _ => finalizing)).map(_ => outcome.get))
    }

  private def finalizing(exitCase: ExitCase, finalizer: ExitCase => Task[Unit]): Task[Unit] =
    try finalizer(exitCase)
    catch case NonFatal(error) => Task.error(error)

  def bracketCase[A, B](acquire: Task[A])(use: A => Task[B])(release: (A, ExitCase) => Task[Unit]): Task[B] =
    shielded(acquire).flatMap(a => guaranteeCase(checkpoint.flatMap(_ => use(a)))(exitCase => release(a, exitCase)))

  def exitCaseOf(error: Throwable): ExitCase =
    error match
      case _: InterruptedException => ExitCase.Canceled
      case _                       => ExitCase.Errored(error)

  private def waitFor[A](fiber: rapid.Fiber[A]): Task[Try[A]] =
    if waitsOnThreads
    then
      Task {
        val settled = CompletableFuture[Try[A]]()
        fiber.onComplete(outcome => settled.complete(outcome): Unit)
        settled.get()
      }
    else fiber.join.attempt

  private def longer(pause: FiniteDuration): FiniteDuration = (pause * 2).max(ShortestPause).min(LongestPause)

  private def interruptibly[A](isDone: => Boolean)(result: => Task[A]): Task[A] =
    def waiting(pause: FiniteDuration): Task[A] =
      Task.defer {
        if waitsOnThreads || isDone
        then result
        else Task.sleep(pause).flatMap(_ => waiting(longer(pause)))
      }
    waiting(ShortestPause)

  private def joinThroughInterrupts[A](fiber: rapid.Fiber[A], done: AtomicBoolean, interrupted: Boolean): Task[A] =
    fiber.join.attempt.flatMap {
      case Failure(_: InterruptedException) if !done.get => joinThroughInterrupts(fiber, done, interrupted = true)
      case outcome                                       =>
        Task {
          if interrupted then Thread.currentThread().interrupt()
          outcome.get
        }
    }

  private def awaitThroughInterrupts(fiber: rapid.Fiber[?]): Unit =
    val finished    = CountDownLatch(1)
    var interrupted = Thread.interrupted()
    fiber.onComplete(_ => finished.countDown())

    @tailrec
    def waiting(): Unit =
      val done =
        try
          finished.await()
          true
        catch
          case _: InterruptedException =>
            interrupted = true
            false
      if !done then waiting()

    waiting()
    if interrupted then Thread.currentThread().interrupt()
  end awaitThroughInterrupts

private object RapidStreamBridge extends StreamBridge[Task, Stream]:
  private given AsyncEffect[Task] = RapidEffect

  private final class Closing(source: ChunkSource[Task, ?, ?]) extends Taskable[Unit]:
    def toTask: Task[Unit] = RapidEffect.shielded(source.abandon)

  def unfoldChunks[R, A](
      acquire: Task[R]
  )(release: (R, ExitCase) => Task[Unit])(pull: R => Task[Option[IndexedSeq[A]]])(using Streamable[Stream, A]): Stream[A] =
    Stream(RapidEffect.shielded(acquire).map { resource =>
      val source          = ChunkSource(resource, release, pull)
      val closing         = Closing(source)
      var chunk           = IndexedSeq.empty[A]
      var position        = 0
      var ended           = false
      def next(): Step[A] =
        if position < chunk.length
        then
          position += 1
          Step.Emit(chunk(position - 1))
        else Step.Skip

      val pulled = source.next.map {
        case Some(more) =>
          chunk = more
          position = 0
          next()
        case None       =>
          ended = true
          Step.Stop
      }.handleError { error =>
        ended = true
        closing.flatMap(_ => Task.error(error))
      }

      val step = Task.defer {
        if position < chunk.length then Task.pure(next())
        else if ended then Task.pure(Step.Stop)
        else pulled
      }

      Pull(step, closing)
    })
  end unfoldChunks

  def foldChunks[A, B](elements: Stream[A], chunkSize: Int, initial: B)(step: (B, IndexedSeq[A]) => Task[B])(using Streamable[Stream, A]): Task[B] =
    Task.defer {
      ChunkFold.checkSize(chunkSize)
      Stream.task(elements.chunk(chunkSize)).flatMap { root =>
        @volatile var inner = List.empty[Pull[Vector[A]]]

        def folding(done: B): Task[B] =
          inner.headOption.getOrElse(root).pull.flatMap {
            case Step.Emit(chunk)           => step(done, chunk).flatMap(folding)
            case Step.Skip                  => folding(done)
            case Step.Concat(pull)          =>
              inner = pull :: inner
              folding(done)
            case Step.Stop if inner.isEmpty => Task.pure(done)
            case Step.Stop                  =>
              inner = inner.tail
              folding(done)
          }

        def closeAll: Task[Unit] =
          inner.map(_.close).collect { case closing: Closing => closing }.foldRight(root.close) { (closing, rest) =>
            RapidEffect.guarantee(closing)(rest)
          }

        RapidEffect.guaranteeCase(folding(initial))(_ => closeAll)
      }
    }
  end foldChunks
