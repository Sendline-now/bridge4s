package bridge4s

import scala.concurrent.Future

import zio.{Runtime, Task, Unsafe}

import bridge4s.behavior.StreamBehavior
import bridge4s.ZioStreamsInstances.given

final class ZioStreamsSpec extends StreamBehavior[Task, TaskStream]:
  protected def run[A](fa: Task[A]): Future[A] = Unsafe.unsafe { unsafe ?=> Runtime.default.unsafe.runToFuture(fa) }

  protected def toList(stream: TaskStream[Int]): Task[List[Int]]                            = stream.runCollect.map(_.toList)
  protected def take(stream: TaskStream[Int], count: Int): Task[List[Int]]                  = stream.take(count).runCollect.map(_.toList)
  protected def nested(stream: TaskStream[Int])(f: Int => TaskStream[Int]): TaskStream[Int] = stream.flatMap(f)
