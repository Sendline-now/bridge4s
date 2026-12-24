package runtime4s

trait Fiber[F[*], A]:
  def join: F[A]
  def cancel: F[Unit]
