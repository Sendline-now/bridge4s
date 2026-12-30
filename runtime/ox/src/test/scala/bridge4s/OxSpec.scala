package bridge4s

import scala.util.Try
import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise, TimeoutException}

import ox.{supervised, timeout}

import bridge4s.OxInstances.given
import bridge4s.behavior.StreamBehavior

final class OxSpec extends StreamBehavior[Direct, DirectFlow]:
  override protected val steps: Int                     = 1000000
  override protected val cancelsByInterrupting: Boolean = true

  protected def run[A](fa: Direct[A]): Future[A] =
    val promise = Promise[A]()
    Thread.ofVirtual().start(() => promise.complete(Try(supervised(fa))): Unit): Unit
    promise.future

  protected def toList(stream: DirectFlow[Int]): Direct[List[Int]]                          = stream.runToList()
  protected def take(stream: DirectFlow[Int], count: Int): Direct[List[Int]]                = stream.take(count).runToList()
  protected def nested(stream: DirectFlow[Int])(f: Int => DirectFlow[Int]): DirectFlow[Int] = stream.flatMap(f(_))

  "ox" should {
    "read as plain code inside a scope, and not compile outside one" in {
      val F           = AsyncEffect[Direct]
      val number: Int = supervised(F.map(F.pure(1))(_ + 1))
      number shouldBe 2
      "val number: Int = AsyncEffect[Direct].pure(1)" shouldNot compile
    }

    "stop at an ox timeout" in {
      val before = System.nanoTime()
      intercept[TimeoutException](supervised(timeout(100.millis)(AsyncEffect[Direct].sleep(1.minute))))
      (System.nanoTime() - before).nanos should be < 5.seconds
    }
  }
