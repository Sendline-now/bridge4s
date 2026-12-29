package bridge4s.examples

import scala.concurrent.duration.*

import cats.effect.IO

import bridge4s.CatsInstances.given

object CatsRetry:
  def page(load: IO[String]): IO[String] =
    Retry[IO](attempts = 3, pause = 100.millis)(load)
