package bridge4s

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{CompletableFuture, ConcurrentLinkedQueue}

import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise}
import scala.jdk.CollectionConverters.*

import rapid.{Forge, Stream, StreamJvmOps, Task}

import bridge4s.RapidInstances.given
import bridge4s.streams.StreamBridge
import bridge4s.behavior.StreamBehavior

final class RapidSpec extends StreamBehavior[Task, Stream]:
  override protected val stopsAtTheLast: Boolean             = false
  override protected val closesNestedWhenStopped: Boolean    = false
  override protected val stopsWhereUncancelableEnds: Boolean = Runtime.version.feature >= 21
  override protected val cancelsByInterrupting: Boolean      = true

  protected def run[A](fa: Task[A]): Future[A] =
    val promise = Promise[A]()
    fa.start.sync().onComplete(outcome => promise.complete(outcome): Unit)
    promise.future

  protected def toList(stream: Stream[Int]): Task[List[Int]]                    = stream.toList
  protected def take(stream: Stream[Int], count: Int): Task[List[Int]]          = stream.take(count).toList
  protected def nested(stream: Stream[Int])(f: Int => Stream[Int]): Stream[Int] = stream.flatMap(f)

  "rapid" should {
    "hand each element to one worker, pull one chunk at a time and close once when several workers read" in {
      val F       = AsyncEffect[Task]
      val pages   = 500
      val pulling = AtomicInteger(0)
      val overlap = AtomicInteger(0)
      val closed  = AtomicInteger(0)

      def rows: Stream[Int] =
        StreamBridge[Task, Stream].unfoldChunks(F.delay(AtomicInteger(0)))((_, _) => F.delay(closed.incrementAndGet(): Unit)) { page =>
          for
            _    <- F.delay(if pulling.incrementAndGet() > 1 then overlap.incrementAndGet(): Unit)
            _    <- F.whenA(page.get % 50 == 0)(F.sleep(1.milli))
            next <- F.delay(page.getAndIncrement())
            _    <- F.delay(pulling.decrementAndGet(): Unit)
          yield Option.when(next < pages)(Vector.tabulate(next % 7)(next * 10 + _))
        }

      val seen   = ConcurrentLinkedQueue[Int]()
      val wanted = (0 until pages).flatMap(page => Vector.tabulate(page % 7)(page * 10 + _))

      for
        _      <- run(rows.parForeach(threads = 8)(Forge(row => Task(seen.add(row): Unit))))
        folded <- run(rows.parFold(0L, threads = 8)((sum, row) => Task(sum + row), _ + _))
      yield
        seen.asScala.toVector.sorted shouldBe wanted
        folded shouldBe wanted.map(_.toLong).sum
        overlap.get shouldBe 0
        closed.get shouldBe 2
    }

    "raise the error of a pull once when several workers read" in {
      val F      = AsyncEffect[Task]
      val boom   = Boom()
      val pulls  = AtomicInteger(0)
      val closed = AtomicReference(List.empty[ExitCase])
      val rows   = StreamBridge[Task, Stream].unfoldChunks[Unit, Int](F.unit)((_, exitCase) => F.delay(closed.updateAndGet(exitCase :: _): Unit)) { _ =>
        F.suspend(if pulls.incrementAndGet() <= 10 then F.pure(Some(Vector(1, 2, 3))) else F.raiseError(boom))
      }
      for _ <- failsWith(rows.parForeach(threads = 8)(Forge(_ => Task.unit)), boom)
      yield
        pulls.get shouldBe 11
        closed.get shouldBe List(ExitCase.Errored(boom))
    }

    "stop pulling when a parallel read is canceled, and read to the end where rapid cannot cancel it" in {
      val F      = AsyncEffect[Task]
      val stops  = Runtime.version.feature >= 21
      val pages  = if stops then Int.MaxValue else 100
      val pulls  = AtomicInteger(0)
      val closed = AtomicInteger(0)
      val rows   = StreamBridge[Task, Stream].unfoldChunks[Unit, Int](F.unit)((_, _) => F.delay(closed.incrementAndGet(): Unit)) { _ =>
        F.map(F.sleep(1.milli))(_ => Some(pulls.incrementAndGet()).filter(_ <= pages).map(Vector(_)))
      }
      for
        _    <- run(F.start(rows.parForeach(threads = 4)(Forge(_ => Task.unit))).flatMap(fiber => eventually(pulls.get > 5).flatMap(_ => fiber.cancel)))
        _    <- run(eventually(closed.get == 1).flatMap(_ => F.sleep(100.millis)))
        first = pulls.get
        _    <- run(F.sleep(100.millis))
      yield
        pulls.get shouldBe (if stops then first else pages + 1)
        closed.get shouldBe 1
    }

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
