package bridge4s.examples

object MyLibrary:
  type Effect[F[*]] = bridge4s.AsyncEffect[F]

  object ZioInstances extends bridge4s.ZioInstances
