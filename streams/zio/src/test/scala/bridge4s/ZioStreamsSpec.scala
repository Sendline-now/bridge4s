package bridge4s

import scala.concurrent.Future

import zio.{Runtime, Task, Unsafe}

import bridge4s.behavior.StreamBehavior
import bridge4s.ZioStreamsInstances.given

final class ZioStreamsSpec extends StreamBehavior[Task, ZioStream]:
  override protected val interruptsOnce: Boolean               = false
  override protected val interruptibleMayCancelItself: Boolean = true

  protected def run[A](fa: Task[A]): Future[A] = Unsafe.unsafe { unsafe ?=> Runtime.default.unsafe.runToFuture(fa) }

  protected def toList(stream: ZioStream[Int]): Task[List[Int]]                          = stream.runCollect.map(_.toList)
  protected def take(stream: ZioStream[Int], count: Int): Task[List[Int]]                = stream.take(count).runCollect.map(_.toList)
  protected def nested(stream: ZioStream[Int])(f: Int => ZioStream[Int]): ZioStream[Int] = stream.flatMap(f)
