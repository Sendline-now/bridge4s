package runtime4s

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.{CancellationException, CompletableFuture, TimeUnit}

import scala.util.control.NonFatal
import scala.concurrent.duration.FiniteDuration

import kyo.*

import runtime4s.streams.{StreamBridge, Streamable}

type KIO[A]     = A < (Async & Abort[Throwable])
type KStream[A] = Stream[A, Async & Abort[Throwable]]

trait KyoInstances:
  given kyoEffect: AsyncEffect[KIO]                                                    = KyoEffect
  given kyoStreamable: [A] => (emitTag: Tag[Emit[Chunk[A]]]) => Streamable[KStream, A] = KyoStreamable(emitTag)
  given kyoBridge: StreamBridge[KIO, KStream]                                          = KyoStreamBridge

object KyoInstances extends KyoInstances

final case class KyoStreamable[A](emitTag: Tag[Emit[Chunk[A]]]) extends Streamable[KStream, A]

private object KyoEffect extends AsyncEffect[KIO]:
  def pure[A](a: A): KIO[A]                             = a
  def delay[A](a: => A): KIO[A]                         = Sync.defer(failing(a))
  def map[A, B](fa: KIO[A])(f: A => B): KIO[B]          = fa.map(a => failing(f(a)))
  def flatMap[A, B](fa: KIO[A])(f: A => KIO[B]): KIO[B] = fa.map(a => failing(f(a)))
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

  def handleErrorWith[A](fa: KIO[A])(f: Throwable => KIO[A]): KIO[A] =
    Abort.recover[Throwable](
      error => failing(f(error)),
      {
        case interrupted: Interrupted => Abort.panic(interrupted)
        case error                    => failing(f(error))
      },
    )(fa)

  def race[A, B](first: KIO[A], second: KIO[B]): KIO[Either[A, B]] =
    Async.raceFirst[Throwable, Either[A, B], Any](List[KIO[Either[A, B]]](map(first)(Left(_)), map(second)(Right(_))))

  def fromCompletableFuture[A](future: => CompletableFuture[A]): KIO[A] =
    suspend {
      val started = future
      handleErrorWith(Sync.ensure(Sync.defer(started.cancel(true): Unit))(Async.fromCompletableFuture(started))) { error =>
        raiseError(FutureFailure.cause(error))
      }
    }

  def start[A](fa: KIO[A]): KIO[runtime4s.Fiber[KIO, A]] =
    Sync.defer {
      val claim = Claim()
      kyo.Fiber.initUnscoped[Throwable, A, Any, Any](claim.interruptible(fa)).map { fiber =>
        new runtime4s.Fiber[KIO, A]:
          def cancel: KIO[Unit] = fiber.interruptAwait.andThen(claim.ended)
          def join: KIO[A]      =
            fiber.getResult.map {
              case Result.Panic(_: Interrupted) => raiseError(CancellationException("the fiber was canceled"))
              case result                       => Abort.get(result)
            }
      }
    }

  def uncancelable[A](fa: KIO[A]): KIO[A] =
    Sync.defer {
      val claim = Claim()
      guaranteeCase(claim.uninterruptible(fa))(_ => claim.ended)
    }

  def guaranteeCase[A](fa: KIO[A])(finalizer: ExitCase => KIO[Unit]): KIO[A] =
    Sync.defer {
      val ended            = AtomicReference[ExitCase](ExitCase.Canceled)
      val finalizerFailure = AtomicReference[Maybe[Throwable]](Absent)

      val guarded: KIO[A] = Scope.run(
        Scope.ensure {
          Async.uninterruptible(
            handleErrorWith(runFinalizer(ended.get, finalizer)) { error =>
              delay(finalizerFailure.set(Present(error)))
            }
          )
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
      val claim    = Claim()
      val acquired = AtomicReference[Maybe[A]](Absent)
      val owned    = map(acquire) { resource =>
        acquired.set(Present(resource))
        resource
      }
      guaranteeCase(flatMap(claim.uninterruptible(owned))(use)) { exitCase =>
        flatMap(claim.ended) { _ =>
          acquired.get match
            case Present(resource) => release(resource, exitCase)
            case Absent            => unit
        }
      }
    }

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
        else Async.fromCompletableFuture(settled).unit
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

  private inline def failing[A](inline fa: KIO[A]): KIO[A] =
    try fa
    catch case NonFatal(error) => Abort.fail(error)

private object KyoStreamBridge extends StreamBridge[KIO, KStream]:

  private def tagOf[A](evidence: Streamable[KStream, A]): Tag[Emit[Chunk[A]]] =
    evidence match
      case derived: KyoStreamable[A @unchecked] => derived.emitTag
      case _                                    =>
        throw UnsupportedOperationException("a Kyo stream needs the Streamable that runtime4s.KyoInstances derives, which carries the Tag of the element type")

  def unfoldChunks[R, A](
      acquire: KIO[R]
  )(release: (R, ExitCase) => KIO[Unit])(pull: R => KIO[Option[IndexedSeq[A]]])(using evidence: Streamable[KStream, A]): KStream[A] =
    val tag                   = tagOf(evidence)
    given Tag[Emit[Chunk[A]]] = tag

    val opened = Sync.defer {
      val ended = AtomicReference[ExitCase](ExitCase.Succeeded)

      def pulling(resource: R): KIO[Option[IndexedSeq[A]]] =
        KyoEffect.suspend {
          ended.set(ExitCase.Canceled)
          pull(resource)
        }

      Scope.acquireRelease(acquire)(resource => release(resource, ended.get)).map { resource =>
        Stream[A, Async & Abort[Throwable]] {
          Loop.foreach {
            Abort.run[Throwable](pulling(resource)).map { result =>
              ended.set(KyoEffect.exitCaseOf(result))
              result match
                case Result.Success(Some(chunk)) => Emit.valueWith(Chunk.from(chunk))(Loop.continue)
                case Result.Success(None)        => Loop.done
                case failed                      => Abort.get(failed).map(_ => Loop.done)
            }
          }
        }
      }
    }

    Stream.unwrap(opened).handle(Scope.run)
  end unfoldChunks

  def foldChunks[A, B](elements: KStream[A], chunkSize: Int, initial: B)(step: (B, IndexedSeq[A]) => KIO[B])(using evidence: Streamable[KStream, A]): KIO[B] =
    val tag                   = tagOf(evidence)
    given Tag[Emit[Chunk[A]]] = tag

    Sync.defer {
      val done = AtomicReference(initial)
      elements
        .rechunk(chunkSize)
        .foreachChunk(chunk => KyoEffect.suspend(step(done.get, chunk.toVector)).map(done.set))
        .andThen(done.get)
    }
