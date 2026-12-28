package runtime4s

import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise}

import rapid.{Stream, Task}

import runtime4s.RapidInstances.given
import runtime4s.streams.StreamBridge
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

  "rapid" should {
    "hand a cancellation of its own to a wait and to a loop inside a native stream" in {
      val F       = AsyncEffect[Task]
      val reached = AtomicInteger(0)
      val future  = CompletableFuture[Option[IndexedSeq[Int]]]()
      val quiet   = StreamBridge[Task, Stream].unfoldChunks[Unit, Int](F.unit)((_, _) => F.unit) { _ =>
        F.suspend {
          reached.incrementAndGet(): Unit
          F.fromCompletableFuture(future)
        }
      }
      val looping = Task(F.forever(F.delay(reached.incrementAndGet())).sync())

      def stopped(task: Task[Any]): Future[Boolean] =
        reached.set(0)
        val ended = Promise[Boolean]()
        val fiber = task.start.sync()
        fiber.onComplete(outcome => ended.success(outcome.isFailure): Unit)
        run(eventually(reached.get > 0).flatMap(_ => F.sleep(20.millis)).flatMap(_ => fiber.cancel)).flatMap(_ => ended.future)

      for
        waited <- stopped(quiet.drain)
        looped <- stopped(looping)
      yield
        (waited, looped) shouldBe (true, true)
        future.isCancelled shouldBe true
    }
  }
