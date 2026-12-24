package runtime4s

enum ExitCase:
  case Succeeded
  case Errored(error: Throwable)
  case Canceled
