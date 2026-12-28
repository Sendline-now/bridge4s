package runtime4s.internal

import java.util.concurrent.{CancellationException, CompletionException, ExecutionException}

import scala.annotation.tailrec

object FutureFailure:

  @tailrec
  def cause(error: Throwable): Throwable = error match
    case _: CompletionException | _: ExecutionException =>
      Option(error.getCause) match
        case Some(inner) if inner ne error => cause(inner)
        case _                             => error
    case _                                              => error

  def whileWaiting(error: Throwable): Throwable = error match
    case canceled: CancellationException =>
      canceled.getCause match
        case inner: CancellationException => inner
        case _                            => canceled
    case _                               => cause(error)
