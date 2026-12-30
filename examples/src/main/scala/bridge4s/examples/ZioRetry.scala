package bridge4s.examples

import scala.concurrent.duration.*

import zio.Task

import bridge4s.ZioInstances.given

object ZioRetry:
  def page(load: Task[String]): Task[String] =
    Retry[Task](attempts = 3, pause = 100.millis)(load)
