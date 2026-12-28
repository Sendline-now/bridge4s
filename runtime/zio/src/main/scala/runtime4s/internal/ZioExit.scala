package runtime4s.internal

import zio.{Cause, Exit}

import runtime4s.ExitCase

object ZioExit:

  def exitCaseOf(exit: Exit[Any, Any]): ExitCase =
    exit match
      case Exit.Success(_)     => ExitCase.Succeeded
      case Exit.Failure(cause) =>
        errorOf(cause) match
          case Some(error) => ExitCase.Errored(error)
          case None        => ExitCase.Canceled

  def errorOf(cause: Cause[Any]): Option[Throwable] =
    cause.failureOption.collect { case error: Throwable => error }.orElse(cause.dieOption)
