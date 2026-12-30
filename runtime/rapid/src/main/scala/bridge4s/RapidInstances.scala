package bridge4s

import java.util.concurrent.locks.LockSupport
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.{CancellationException, CompletableFuture, CountDownLatch, ExecutionException, TimeUnit, TimeoutException}

import scala.annotation.tailrec
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}
import scala.concurrent.duration.{Duration, FiniteDuration}

import rapid.task.{Pure, Taskable, UnitTask}
import rapid.{Pull, Step, Stream, Task}

import bridge4s.streams.{StreamBridge, Streamable}
import bridge4s.internal.{AnyStreamable, ChunkFold, ChunkSource, FutureFailure, ThreadCall, TimeSlice}

type RapidStream[A] = Stream[A]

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
  def sleep(duration: FiniteDuration): Task[Unit]          = Task.sleep(wholeMillis(duration))

  def handleErrorWith[A](fa: Task[A])(f: Throwable => Task[A]): Task[A] =
    fa.handleError {
      case interrupted: InterruptedException => Task.error(interrupted)
      case error                             =>
        try f(error)
        catch case NonFatal(thrown) => Task.error(thrown)
    }

  private def wholeMillis(duration: FiniteDuration): FiniteDuration =
    val millis = FiniteDuration(duration.toMillis, TimeUnit.MILLISECONDS)
    if duration > millis then millis + FiniteDuration(1, TimeUnit.MILLISECONDS) else millis

  def interruptible[A](body: => A): Task[A] =
    if waitsOnThreads then Task(body) else ThreadCall[Task, A](body)(using this)

  def fromCompletableFuture[A](future: => CompletableFuture[A]): Task[A] =
    if waitsOnThreads then Task(holding(future)) else Task.defer(polling(future))

  private def resultOf[A](started: CompletableFuture[A]): A =
    try started.get()
    catch case failed: (ExecutionException | CancellationException) => throw FutureFailure.whileWaiting(failed)

  private def holding[A](started: CompletableFuture[A]): A =
    try resultOf(started)
    catch
      case interrupted: InterruptedException =>
        started.cancel(true): Unit
        throw interrupted

  private def briefly(started: CompletableFuture[?]): Unit =
    try started.get(ShortestWait.toNanos, TimeUnit.NANOSECONDS): Unit
    catch
      case _: InterruptedException                                            => Thread.currentThread().interrupt()
      case _: (TimeoutException | ExecutionException | CancellationException) => ()

  private def polling[A](started: CompletableFuture[A]): Task[A] =
    Task(briefly(started)).flatMap(_ => interruptibly(started.isDone)(Task(resultOf(started)))).handleError { error =>
      if error.isInstanceOf[InterruptedException] then started.cancel(true): Unit
      Task.error(error)
    }

  def start[A](fa: Task[A]): Task[Fiber[Task, A]] =
    fa.start.map { fiber =>
      val done = AtomicBoolean(false)
      fiber.onComplete(_ => done.set(true))
      new Fiber[Task, A]:
        def cancel: Task[Unit] = leaving(ending(fiber))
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
        if running
        then Task.sleep(pause).flatMap(_ => canceling(longer(pause)))
        else fiber.join.attempt.map(_ => ())
      }

    if waitsOnThreads
    then fiber.cancel.map(_ => awaitThroughInterrupts(fiber))
    else shielded(canceling(Duration.Zero))
  end ending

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
          leaving(ending(one).flatMap(_ => ending(other)).map(_ => outcome.get))
        }
      }
    }

  def tailRecM[A, B](initial: A)(f: A => Task[Either[A, B]]): Task[B] = Task.defer(looping(initial, TimeSlice())(f))

  private def looping[A, B](state: A, slice: TimeSlice)(f: A => Task[Either[A, B]]): Task[B] =
    Task.defer {
      if Thread.interrupted() then raiseCancellation.flatMap(_ => f(state))
      else if slice.isOver() then yielding.flatMap(_ => f(state))
      else f(state)
    }.flatMap {
      case Left(next)   => looping(next, slice)(f)
      case Right(value) => Task.pure(value)
    }

  private def yielding: Task[Unit] = if waitsOnThreads then Task(LockSupport.parkNanos(1)) else Task(()).start.flatMap(_.join)

  private def raiseCancellation: Task[Unit] =
    if waitsOnThreads
    then Task.error(InterruptedException())
    else Task(Thread.currentThread().interrupt()).flatMap(_ => Task.sleep(ShortestPause))

  private def checkpoint: Task[Unit] = Task.defer(if waitsOnThreads && Thread.interrupted() then raiseCancellation else Task.unit)

  private def leaving[A](region: Task[A]): Task[A] =
    if waitsOnThreads then region.attempt.flatMap(outcome => checkpoint.map(_ => outcome.get)) else region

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

private final class Unread[A](chunk: IndexedSeq[A]):
  private val position = AtomicInteger(0)

  def next(): Step[A] =
    if position.get >= chunk.length then Step.Skip
    else
      val index = position.getAndIncrement()
      if index < chunk.length then Step.Emit(chunk(index)) else Step.Skip

private final class Turn:
  private val taken = AtomicReference(Option.empty[CompletableFuture[Unit]])

  def apply[A](work: => Task[Step[A]]): Task[Step[A]] =
    Task.defer {
      val mine = CompletableFuture[Unit]()
      if taken.compareAndSet(None, Some(mine))
      then
        Task.defer(work).attempt.map { outcome =>
          taken.set(None)
          mine.complete(()): Unit
          outcome.get
        }
      else
        taken.get match
          case Some(other) => RapidEffect.fromCompletableFuture(other.copy()).map(_ => Step.Skip)
          case None        => Task.pure(Step.Skip)
    }

private object RapidStreamBridge extends StreamBridge[Task, Stream]:
  private given AsyncEffect[Task] = RapidEffect

  private final class Closing(source: ChunkSource[Task, ?, ?]) extends Taskable[Unit]:
    @volatile private var closed = false

    def isClosed: Boolean = closed

    def toTask: Task[Unit] =
      Task.defer {
        closed = true
        RapidEffect.shielded(source.abandon)
      }

  def unfoldChunks[R, A](
      acquire: Task[R]
  )(release: (R, ExitCase) => Task[Unit])(pull: R => Task[Option[IndexedSeq[A]]])(using Streamable[Stream, A]): Stream[A] =
    Stream(RapidEffect.shielded(acquire).map { resource =>
      val source  = ChunkSource(resource, release, pull)
      val closing = Closing(source)
      val turn    = Turn()

      @volatile var unread = Unread(IndexedSeq.empty[A])
      @volatile var ended  = false

      val pulled = source.next.map {
        case Some(more) =>
          val chunk = Unread(more)
          val first = chunk.next()
          unread = chunk
          first
        case None       =>
          ended = true
          Step.Stop
      }.handleError { error =>
        ended = true
        closing.flatMap(_ => Task.error(error))
      }

      def next(whenRead: => Task[Step[A]]): Task[Step[A]] =
        unread.next() match
          case Step.Skip => if ended || closing.isClosed then Task.pure(Step.Stop) else whenRead
          case element   => Task.pure(element)

      val step = Task.defer(next(turn(next(pulled))))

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
