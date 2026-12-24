package runtime4s.examples

import scala.concurrent.duration.*

import ox.supervised

import runtime4s.Direct

import runtime4s.OxInstances.given

object OxRetry:
  def page(load: () => String): String =
    supervised(Retry[Direct](attempts = 3, pause = 100.millis)(load()))
