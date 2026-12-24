package runtime4s

import java.util.concurrent.{CompletionException, ExecutionException}

import scala.annotation.tailrec

private[runtime4s] object FutureFailure:

  @tailrec
  def cause(error: Throwable): Throwable = error match
    case _: CompletionException | _: ExecutionException =>
      Option(error.getCause) match
        case Some(inner) if inner ne error => cause(inner)
        case _                             => error
    case _                                              => error
