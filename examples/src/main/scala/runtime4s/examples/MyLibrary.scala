package runtime4s.examples

object MyLibrary:
  type Effect[F[*]] = runtime4s.AsyncEffect[F]

  object ZioInstances extends runtime4s.ZioInstances
