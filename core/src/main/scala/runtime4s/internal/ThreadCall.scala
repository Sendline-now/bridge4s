package runtime4s.internal

import java.util.concurrent.{CompletableFuture, ExecutorService, Executors}

import runtime4s.{AsyncEffect, ExitCase}

final class ThreadCall[A](body: => A) extends Runnable:
  private val result = CompletableFuture[Either[Throwable, A]]()
  private val ended  = CompletableFuture[Unit]()

  private var worker   = Option.empty[Thread]
  private var canceled = false

  def begin(): CompletableFuture[Either[Throwable, A]] =
    ThreadCall.threads.execute(this)
    result

  def run(): Unit =
    val isWanted = synchronized {
      if !canceled then worker = Some(Thread.currentThread())
      !canceled
    }

    if isWanted then
      val outcome =
        try Right(body)
        catch case error: Throwable => Left(error)

      synchronized { worker = None }
      Thread.interrupted(): Unit
      result.complete(outcome): Unit
      ended.complete(()): Unit
  end run

  def cancel(): CompletableFuture[Unit] =
    synchronized {
      canceled = true
      worker match
        case Some(thread) => thread.interrupt()
        case None         => ended.complete(()): Unit
    }
    ended

object ThreadCall:

  private lazy val threads: ExecutorService = Executors.newCachedThreadPool { work =>
    val thread = Thread(work, "runtime4s-blocking")
    thread.setDaemon(true)
    thread
  }

  def apply[F[*], A](body: => A)(using F: AsyncEffect[F]): F[A] =
    F.suspend {
      val call = new ThreadCall(body)

      val outcome = F.guaranteeCase(F.fromCompletableFuture(call.begin())) {
        case ExitCase.Canceled => F.fromCompletableFuture(call.cancel())
        case _                 => F.unit
      }

      F.flatMap(outcome)(F.fromEither)
    }
