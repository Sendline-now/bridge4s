package bridge4s

object syntax:
  extension [F[*], A](fa: F[A])(using F: Effect[F])
    def map[B](f: A => B): F[B]        = F.map(fa)(f)
    def flatMap[B](f: A => F[B]): F[B] = F.flatMap(fa)(f)
