package runtime4s

import scala.concurrent.{Future, Promise}

import rapid.{Stream, Task}

import runtime4s.RapidInstances.given
import runtime4s.behavior.StreamBehavior

final class RapidSpec extends StreamBehavior[Task, Stream]:
  override protected val stopsAtTheLast: Boolean             = false
  override protected val closesNestedWhenStopped: Boolean    = false
  override protected val stopsWhereUncancelableEnds: Boolean = Runtime.version.feature >= 21

  protected def run[A](fa: Task[A]): Future[A] =
    val promise = Promise[A]()
    fa.start.sync().onComplete(outcome => promise.complete(outcome): Unit)
    promise.future

  protected def toList(stream: Stream[Int]): Task[List[Int]]                    = stream.toList
  protected def take(stream: Stream[Int], count: Int): Task[List[Int]]          = stream.take(count).toList
  protected def nested(stream: Stream[Int])(f: Int => Stream[Int]): Stream[Int] = stream.flatMap(f)
