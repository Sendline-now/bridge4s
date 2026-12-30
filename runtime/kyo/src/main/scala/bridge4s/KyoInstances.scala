package bridge4s

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.{CancellationException, CompletableFuture, TimeUnit}

import scala.util.control.NonFatal
import scala.concurrent.duration.FiniteDuration

import kyo.*
import kyo.kernel.internal.Pending

import bridge4s.streams.{StreamBridge, Streamable}
import bridge4s.internal.{ChunkFold, ChunkSource, FutureFailure, ThreadCall}

type KIO[A]     = A < (Async & Abort[Throwable])
type KStream[A] = Stream[A, Async & Abort[Throwable]]

trait KyoInstances:
  given kyoEffect: AsyncEffect[KIO]                                                    = KyoEffect
  given kyoStreamable: [A] => (emitTag: Tag[Emit[Chunk[A]]]) => Streamable[KStream, A] = KyoStreamable(emitTag)
  given kyoBridge: StreamBridge[KIO, KStream]                                          = KyoStreamBridge

object KyoInstances extends KyoInstances

private final class KyoStreamable[A](val emitTag: Tag[Emit[Chunk[A]]]) extends Streamable[KStream, A]

private object KyoEffect extends AsyncEffect[KIO]:
  def pure[A](a: A): KIO[A]                             = a
  def delay[A](a: => A): KIO[A]                         = Sync.defer(failing(a))
  def map[A, B](fa: KIO[A])(f: A => B): KIO[B]          = deferred(fa).map(a => failing(f(a)))
  def flatMap[A, B](fa: KIO[A])(f: A => KIO[B]): KIO[B] = deferred(fa).map(a => failing(f(a)))
  def raiseError[A](error: Throwable): KIO[A]           = Abort.fail(error)
  override def suspend[A](fa: => KIO[A]): KIO[A]        = Sync.defer(failing(fa))
  override def monotonic: KIO[FiniteDuration]           = Clock.nowMonotonic.map(now => FiniteDuration(now.toNanos, TimeUnit.NANOSECONDS))
  override def realTime: KIO[java.time.Instant]         = Clock.now.map(_.toJava)
  def sleep(duration: FiniteDuration): KIO[Unit]        = Async.sleep(Duration.fromScala(duration))

  def interruptible[A](body: => A): KIO[A] =
    Sync.defer {
      val call = new ThreadCall(body)
      Sync.ensure(Sync.defer(call.cancel().join(): Unit)) {
        Sync.defer(Async.fromCompletableFuture(call.begin())).map(fromEither)
      }
    }

  def handleErrorWith[A](fa: KIO[A])(f: Throwable => KIO[A]): KIO[A] = Sync.defer(recovering(fa)(f))

  override def attempt[A](fa: KIO[A]): KIO[Either[Throwable, A]] =
    Abort.run[Throwable](fa).map { result =>
      result.foldError(
        value => Right(value),
        _.failureOrPanic match
          case interrupted: Interrupted => Abort.panic(interrupted)
          case error                    => Left(error),
      )
    }

  private def recovering[A](fa: KIO[A])(f: Throwable => KIO[A]): KIO[A] =
    Abort.run[Throwable](fa).map { result =>
      result.foldError(
        _ => Abort.get(result),
        _.failureOrPanic match
          case interrupted: Interrupted => Abort.panic(interrupted)
          case error                    => failing(f(error)),
      )
    }

  def tailRecM[A, B](initial: A)(f: A => KIO[Either[A, B]]): KIO[B] =
    flatMap(suspend(f(initial))) {
      case Left(next)   => tailRecM(next)(f)
      case Right(value) => pure(value)
    }

  def race[A, B](first: KIO[A], second: KIO[B]): KIO[Either[A, B]] =
    val sides = flatMap(started(first))(one => map(started(second))(other => (one, other)))
    bracketCase(sides) { (one, other) =>
      val firstEnded = CompletableFuture[Boolean]()
      for
        _       <- one.onEnd(firstEnded.complete(true): Unit)
        _       <- other.onEnd(firstEnded.complete(false): Unit)
        isFirst <- fromCompletableFuture(firstEnded)
        result  <- if isFirst then map(one.join)(Left(_)) else map(other.join)(Right(_))
      yield result
    } { case ((one, other), _) =>
      one.interrupt.andThen(other.interrupt).andThen(one.cancel).andThen(other.cancel)
    }

  def fromCompletableFuture[A](future: => CompletableFuture[A]): KIO[A] =
    suspend {
      val started = future
      if started.isDone then Abort.get(started.handle(settled[A]).join())
      else
        Sync.ensure(Sync.defer(if !started.isDone then started.cancel(true): Unit)) {
          Sync.Unsafe.defer {
            val promise = Promise.Unsafe.init[A, Abort[Throwable]]()
            started.whenComplete((value, error) => promise.completeDiscard(settled(value, error))): Unit
            promise.safe.get
          }
        }
    }

  private def settled[A](value: A, error: Throwable | Null): Result[Throwable, A] =
    error match
      case null              => Result.succeed(value)
      case failed: Throwable => Result.fail(FutureFailure.cause(failed))

  def start[A](fa: KIO[A]): KIO[bridge4s.Fiber[KIO, A]] = started(fa)

  private def started[A](fa: KIO[A]): KIO[Started[A]] =
    Sync.defer {
      val claim = Claim()
      kyo.Fiber.initUnscoped[Throwable, A, Any, Any](claim.interruptible(fa)).map(Started(_, claim))
    }

  private final class Started[A](fiber: kyo.Fiber[A, Abort[Throwable]], claim: Claim) extends bridge4s.Fiber[KIO, A]:
    def interrupt: KIO[Unit]              = fiber.interrupt.unit
    def onEnd(action: => Unit): KIO[Unit] = fiber.onComplete(_ => Sync.defer(action))
    def cancel: KIO[Unit]                 = fiber.interruptAwait.andThen(claim.ended)
    def join: KIO[A]                      =
      fiber.uninterruptible.map(_.getResult).map {
        case Result.Panic(_: Interrupted) => raiseError(CancellationException("the fiber was canceled"))
        case result                       => Abort.get(result)
      }

  def uncancelable[A](fa: KIO[A]): KIO[A] =
    Sync.defer {
      val claim = Claim()
      Scope.run(Scope.ensure(claim.ended).andThen(claim.uninterruptible(fa)))
    }

  def guaranteeCase[A](fa: KIO[A])(finalizer: ExitCase => KIO[Unit]): KIO[A] =
    Sync.defer {
      val ended            = AtomicReference[ExitCase](ExitCase.Canceled)
      val finalizerFailure = AtomicReference[Maybe[Throwable]](Absent)

      val guarded: KIO[A] = Scope.run(
        Scope.ensure {
          handleErrorWith(runFinalizer(ended.get, finalizer)) { error =>
            delay(finalizerFailure.set(Present(error)))
          }
        }.andThen {
          Abort.run[Throwable](fa).map { result =>
            ended.set(exitCaseOf(result))
            Abort.get(result)
          }
        }
      )

      guarded.map { value =>
        finalizerFailure.get match
          case Present(error) => raiseError(error)
          case Absent         => pure(value)
      }
    }
  end guaranteeCase

  def bracketCase[A, B](acquire: KIO[A])(use: A => KIO[B])(release: (A, ExitCase) => KIO[Unit]): KIO[B] =
    Sync.defer {
      val owned = Owned(acquire)
      guaranteeCase(flatMap(owned.acquire)(use))(exitCase => owned.release(release(_, exitCase)))
    }

  final class Owned[A](resource: KIO[A]):
    private val claim    = Claim()
    private val acquired = AtomicReference[Option[A]](None)

    def acquire: KIO[A] =
      claim.uninterruptible(resource.map { value =>
        acquired.set(Some(value))
        value
      })

    def release(close: A => KIO[Unit]): KIO[Unit] =
      flatMap(claim.ended) { _ =>
        acquired.get match
          case Some(value) => close(value)
          case None        => unit
      }
  end Owned

  private final class Claim:
    private val claimed = AtomicBoolean(false)
    private val settled = CompletableFuture[Unit]()

    def interruptible[A](fa: KIO[A]): KIO[A] =
      guaranteeCase(claiming(fa))(_ => settling)

    def uninterruptible[A](fa: KIO[A]): KIO[A] =
      Async.uninterruptible(claiming(Abort.run[Throwable](fa).map(result => settling.andThen(Abort.get(result)))))

    def ended: KIO[Unit] =
      suspend {
        if claimed.compareAndSet(false, true) || settled.isDone
        then unit
        else Async.fromCompletableFuture(settled.copy()).unit
      }

    private def settling: KIO[Unit] = Sync.defer(settled.complete(()): Unit)

    private def claiming[A](fa: => KIO[A]): KIO[A] =
      suspend {
        if claimed.compareAndSet(false, true)
        then fa
        else raiseError(CancellationException("canceled before it began"))
      }
  end Claim

  def exitCaseOf(result: Result[Throwable, Any]): ExitCase =
    result.foldError(
      _ => ExitCase.Succeeded,
      _.failureOrPanic match
        case _: Interrupted => ExitCase.Canceled
        case error          => ExitCase.Errored(error),
    )

  private def deferred[A](fa: KIO[A]): KIO[A] =
    fa match
      case _: Pending[?, ?] => fa
      case _                => Sync.defer(fa)

  private inline def failing[A](inline fa: KIO[A]): KIO[A] =
    try fa
    catch case NonFatal(error) => Abort.fail(error)

private object KyoStreamBridge extends StreamBridge[KIO, KStream]:
  private given AsyncEffect[KIO] = KyoEffect

  private def tagOf[A](evidence: Streamable[KStream, A]): Tag[Emit[Chunk[A]]] =
    evidence match
      case derived: KyoStreamable[A @unchecked] => derived.emitTag
      case _                                    =>
        throw UnsupportedOperationException("a Kyo stream needs the Streamable that bridge4s.KyoInstances derives, which carries the Tag of the element type")

  def unfoldChunks[R, A](
      acquire: KIO[R]
  )(release: (R, ExitCase) => KIO[Unit])(pull: R => KIO[Option[IndexedSeq[A]]])(using evidence: Streamable[KStream, A]): KStream[A] =
    val tag                   = tagOf(evidence)
    given Tag[Emit[Chunk[A]]] = tag

    def reading(source: ChunkSource[KIO, R, A]): KStream[A] =
      Stream {
        Loop.foreach {
          source.next.map {
            case Some(chunk) if chunk.isEmpty => Loop.continue
            case Some(chunk)                  => Emit.valueWith(Chunk.from(chunk))(Loop.continue)
            case None                         => Loop.done
          }
        }
      }

    val opened = Sync.defer {
      val owned = KyoEffect.Owned(acquire.map(ChunkSource(_, release, pull)))
      Scope.ensure(owned.release(_.abandon)).andThen(owned.acquire).map(reading)
    }

    Stream.unwrap(opened).handle(Scope.run)
  end unfoldChunks

  def foldChunks[A, B](elements: KStream[A], chunkSize: Int, initial: B)(step: (B, IndexedSeq[A]) => KIO[B])(using evidence: Streamable[KStream, A]): KIO[B] =
    val tag                   = tagOf(evidence)
    given Tag[Emit[Chunk[A]]] = tag

    KyoEffect.suspend {
      val folded = ChunkFold(chunkSize, initial)(step)
      elements.foreachChunk(chunk => folded.add(chunk.toVector)).andThen(folded.finish)
    }
