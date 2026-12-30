package bridge4s.behavior

import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.concurrent.duration.*

import bridge4s.syntax.*
import bridge4s.{AsyncEffect, ExitCase}
import bridge4s.streams.{StreamBridge, Streamable}

abstract class StreamBehavior[F[*], S[*]](using F: AsyncEffect[F], S: StreamBridge[F, S], ints: Streamable[S, Int]) extends AsyncEffectBehavior[F]:

  protected def toList(stream: S[Int]): F[List[Int]]
  protected def take(stream: S[Int], count: Int): F[List[Int]]

  protected def nested(stream: S[Int])(f: Int => S[Int]): S[Int]

  protected val stopsAtTheLast: Boolean          = true
  protected val closesNestedWhenStopped: Boolean = true

  protected final class Sources:
    val opened: AtomicReference[List[Int]] = AtomicReference(Nil)
    val closed: AtomicReference[List[Int]] = AtomicReference(Nil)

    def one(name: Int, last: F[Option[IndexedSeq[Int]]] = F.pure(None), size: Int = 1): S[Int] =
      S.unfoldChunks[AtomicBoolean, Int](F.delay {
        opened.updateAndGet(name :: _): Unit
        AtomicBoolean(false)
      })((_, _) => F.delay(closed.updateAndGet(name :: _): Unit)) { read =>
        F.suspend(if read.getAndSet(true) then last else F.pure(Some(Vector.fill(size)(name))))
      }

    def three(last: F[Option[IndexedSeq[Int]]]): S[Int] =
      nested(one(1))(first => nested(one(first + 1))(second => one(second + 1, last)))

    def allClosed: Boolean = opened.get.sorted == closed.get.sorted

  protected final class Source(chunks: Int, chunkSize: Int = 3, last: => F[Option[IndexedSeq[Int]]] = F.pure(None)):
    val opened: AtomicInteger                   = AtomicInteger(0)
    val afterEnd: AtomicInteger                 = AtomicInteger(0)
    val closed: AtomicReference[List[ExitCase]] = AtomicReference(Nil)
    val stream: S[Int]                          =
      S.unfoldChunks[AtomicInteger, Int](F.delay {
        opened.incrementAndGet(): Unit
        AtomicInteger(0)
      })((_, exitCase) => F.delay(closed.updateAndGet(exitCase :: _): Unit)) { pulled =>
        F.suspend {
          val index = pulled.getAndIncrement()
          if index < chunks then F.pure(Some((1 to chunkSize).map(_ + index * chunkSize)))
          else
            if index > chunks then afterEnd.incrementAndGet(): Unit
            last
        }
      }

  "A stream made of chunks" should {
    "open its source when it runs, keep the order and close the source" in {
      val source = Source(chunks = 4)
      source.opened.get shouldBe 0
      for
        first  <- run(toList(source.stream))
        second <- run(toList(source.stream))
        _      <- run(eventually(source.closed.get.size == 2))
      yield
        first shouldBe (1 to 12).toList
        second shouldBe first
        source.opened.get shouldBe 2
        source.closed.get shouldBe List(ExitCase.Succeeded, ExitCase.Succeeded)
        source.afterEnd.get shouldBe 0
    }

    "go on after an empty chunk" in {
      val chunks = List(IndexedSeq(1), IndexedSeq.empty, IndexedSeq(2, 3))
      val stream = S.unfoldChunks(F.delay(chunks.iterator))((_, _) => F.unit)(left => F.delay(left.nextOption()))
      run(toList(stream)).map(_ shouldBe List(1, 2, 3))
    }

    "hand over a chunk before the next one is there" in {
      val source = Source(chunks = 1, chunkSize = 4, last = F.map(F.sleep(1.minute))(_ => None))
      for
        taken <- run(take(source.stream, 3))
        _     <- run(eventually(source.closed.get.nonEmpty))
      yield
        taken shouldBe List(1, 2, 3)
        source.closed.get shouldBe List(ExitCase.Succeeded)
    }

    "raise the error of a pull and tell the source" in {
      val boom   = Boom()
      val source = Source(chunks = 1, last = F.raiseError(boom))
      val thrown = Source(chunks = 1, last = throw boom)
      for
        _ <- failsWith(toList(source.stream), boom)
        _ <- failsWith(toList(thrown.stream), boom)
        _ <- run(eventually(source.closed.get.nonEmpty && thrown.closed.get.nonEmpty))
      yield (source.closed.get ++ thrown.closed.get) shouldBe List(ExitCase.Errored(boom), ExitCase.Errored(boom))
    }

    "close its source when the reader is canceled" in {
      val source = Source(chunks = 1, last = F.map(F.sleep(1.minute))(_ => None))
      for _ <- run(for
                 fiber <- F.start(toList(source.stream))
                 _     <- eventually(source.opened.get == 1)
                 _     <- F.sleep(50.millis)
                 _     <- fiber.cancel
                 _     <- eventually(source.closed.get.nonEmpty)
               yield ())
      yield source.closed.get shouldBe List(ExitCase.Canceled)
    }

    "close a source that was being opened when the reader was canceled" in {
      val opening = AtomicInteger(0)
      val opened  = AtomicInteger(0)
      val closed  = AtomicReference(List.empty[ExitCase])

      def reading(wait: F[Unit]): S[Int] =
        S.unfoldChunks[Int, Int](F.map(F.flatMap(F.delay(opening.incrementAndGet()))(_ => wait))(_ => opened.incrementAndGet()))((_, exitCase) =>
          F.delay(closed.updateAndGet(exitCase :: _): Unit)
        )(_ => F.map(F.sleep(1.minute))(_ => None))

      def canceling(wait: F[Unit], round: Int): F[Unit] =
        for
          fiber <- F.start(toList(reading(wait)))
          _     <- eventually(opening.get == round)
          _     <- fiber.cancel
          _     <- eventually(closed.get.size == opened.get)
        yield ()

      for
        _ <- run(canceling(F.delay(busy(150.millis)), 1))
        _ <- run(canceling(F.sleep(150.millis), 2))
        _ <- run(F.sleep(200.millis))
      yield closed.get.size shouldBe opened.get
    }

    "close its source when the reader is canceled in a step of its own" in {
      val source = Source(chunks = 4)
      val reads  = AtomicInteger(0)
      for _ <- run(for
                 fiber <- F.start(S.foldChunks(source.stream, 2, 0)((_, _) => F.map(F.delay(reads.incrementAndGet()).flatMap(_ => F.sleep(1.minute)))(_ => 0)))
                 _     <- eventually(reads.get == 1)
                 _     <- fiber.cancel
                 _     <- eventually(source.closed.get.nonEmpty)
               yield ())
      yield
        reads.get shouldBe 1
        source.closed.get.size shouldBe 1
        source.closed.get.head should (be(ExitCase.Canceled) or be(ExitCase.Succeeded))
    }

    "fold in chunks of the size given, each time it runs" in {
      val folded = S.foldChunks(Source(chunks = 4, chunkSize = 5).stream, 8, List.empty[Int])((sizes, chunk) => F.delay(chunk.size :: sizes))
      for
        first  <- run(folded)
        second <- run(folded)
        empty  <- run(S.foldChunks(Source(chunks = 0).stream, 8, 7)((_, _) => F.pure(0)))
      yield
        first shouldBe List(4, 8, 8)
        second shouldBe first
        empty shouldBe 7
    }

    "raise the error of a fold and close the source" in {
      val boom   = Boom()
      val source = Source(chunks = 4)
      for
        _ <- failsWith(S.foldChunks(source.stream, 2, 0)((_, _) => F.raiseError(boom)), boom)
        _ <- run(eventually(source.closed.get.nonEmpty))
      yield source.closed.get.size shouldBe 1
    }

    "decide what to pull each time it pulls" in {
      val pulls = AtomicInteger(0)
      val rows  = S.unfoldChunks(F.delay(Iterator(Vector(1), Vector(2))))((_, _) => F.unit) { pages =>
        pulls.incrementAndGet(): Unit
        F.pure(pages.nextOption())
      }
      run(take(rows, 4)).map { read =>
        read shouldBe List(1, 2)
        pulls.get shouldBe 3
      }
    }

    "ask for nothing after the last element taken" in {
      val pulls = AtomicInteger(0)
      val boom  = Boom("one pull too many")
      val rows  = S.unfoldChunks(F.unit)((_, _) => F.unit) { _ =>
        F.suspend(if pulls.incrementAndGet() == 1 then F.pure(Some(Vector(1, 2))) else F.raiseError(boom))
      }
      if stopsAtTheLast
      then
        run(take(rows, 2)).map { taken =>
          taken shouldBe List(1, 2)
          pulls.get shouldBe 1
        }
      else failsWith(take(rows, 2), boom).map(_ => pulls.get shouldBe 2)
    }

    "raise the error of a release after the end, and add it to the error of a pull" in {
      val read  = Boom("read")
      val close = Boom("close")
      val count = AtomicInteger(0)

      def rows(last: F[Option[IndexedSeq[Int]]]): S[Int] =
        S.unfoldChunks(F.unit)((_, _) => F.flatMap(F.delay(count.incrementAndGet()))(_ => F.raiseError(close)))(_ => last)

      for
        _ <- failsWith(toList(rows(F.pure(None))), close)
        _ <- failsWith(S.foldChunks(rows(F.pure(None)), 2, 0)((_, _) => F.pure(0)), close)
        _ <- failsWith(toList(rows(F.raiseError(read))), read)
      yield
        read.getSuppressed.toList shouldBe List(close)
        count.get shouldBe 3
    }

    "refuse a chunk size below one when it runs, before it opens the source" in {
      val source = Source(chunks = 2)
      val steps  = AtomicInteger(0)

      def folded(size: Int): F[Either[Throwable, Int]] =
        F.attempt(S.foldChunks(source.stream, size, 0) { (_, _) =>
          F.suspend(if steps.incrementAndGet() > 5 then F.raiseError(Boom("no end")) else F.pure(0))
        })

      for
        zero     <- run(folded(0))
        negative <- run(folded(-1))
      yield
        List(zero, negative).map(_.left.map(_.getClass)) shouldBe List.fill(2)(Left(classOf[IllegalArgumentException]))
        (source.opened.get, steps.get) shouldBe (0, 0)
    }

    "fill its chunks whatever the sizes and the gaps of the source" in {
      val pulls   = AtomicInteger(0)
      val chunks  = List(Vector(1), Vector.empty, Vector(2, 3), Vector(4, 5, 6, 7, 8, 9, 10), Vector.empty)
      val rows    = S.unfoldChunks(F.delay(chunks.iterator))((_, _) => F.unit) { left =>
        F.delay {
          pulls.incrementAndGet(): Unit
          left.nextOption()
        }
      }
      val folding = S.foldChunks(rows, 3, List.empty[(Int, List[Int])])((seen, chunk) => F.delay((pulls.get, chunk.toList) :: seen))
      run(folding).map(_.reverse shouldBe List((3, List(1, 2, 3)), (4, List(4, 5, 6)), (4, List(7, 8, 9)), (6, List(10))))
    }

    "drop an unfinished chunk when the source fails" in {
      val boom  = Boom()
      val steps = AtomicReference(List.empty[List[Int]])
      val rows  = Source(chunks = 2, chunkSize = 4, last = F.raiseError(boom))
      for _ <- failsWith(S.foldChunks(rows.stream, 3, 0)((_, chunk) => F.delay(steps.updateAndGet(chunk.toList :: _).size)), boom)
      yield steps.get.reverse shouldBe List(List(1, 2, 3), List(4, 5, 6))
    }

    "close every source of a stream made of streams, however a fold of it ends" in {
      val boom    = Boom()
      val sources = Sources()
      val waits   = F.map(F.sleep(1.minute))(_ => 0)

      def folding(last: F[Option[IndexedSeq[Int]]])(step: Int => F[Int]): F[Int] =
        S.foldChunks(sources.three(last), 1, 0)((_, chunk) => step(chunk.sum))

      def canceling(reading: F[Int], opened: Int): F[Unit] =
        for
          fiber <- F.start(reading)
          _     <- eventually(sources.opened.get.size == opened)
          _     <- F.sleep(50.millis)
          _     <- fiber.cancel
          _     <- eventually(sources.allClosed)
        yield ()

      for
        read   <- run(toList(sources.three(F.pure(None))))
        folded <- run(folding(F.pure(None))(F.pure))
        _      <- failsWith(folding(F.raiseError(boom))(F.pure), boom)
        _      <- failsWith(folding(F.pure(None))(_ => F.raiseError(boom)), boom)
        _      <- run(eventually(sources.allClosed))
        _      <- run(canceling(folding(F.map(waits)(_ => None))(F.pure), opened = 15))
        _      <- run(canceling(folding(F.pure(None))(_ => waits), opened = 18))
      yield
        (read, folded) shouldBe (List(3), 3)
        sources.opened.get.size shouldBe 18
    }

    "close every source of a stream made of streams when its own reader stops early" in {
      val boom   = Boom()
      val failed = Sources()
      val enough = Sources()
      for
        _     <- failsWith(toList(failed.three(F.raiseError(boom))), boom)
        taken <- run(take(nested(enough.one(1))(one => enough.one(one + 1, size = 2)), 1))
        _     <- run(F.sleep(100.millis))
      yield
        taken shouldBe List(2)
        List(failed, enough).map(_.allClosed) shouldBe List.fill(2)(closesNestedWhenStopped)
    }

    "close a source that opened in a future or a blocking call while the reader was canceled" in {
      val opened = AtomicInteger(0)
      val closed = AtomicInteger(0)

      def open(): Int =
        val name = opened.incrementAndGet()
        Thread.sleep(100)
        name

      def canceling(acquire: F[Int], round: Int): F[Unit] =
        val rows = S.unfoldChunks[Int, Int](acquire)((_, _) => F.delay(closed.incrementAndGet(): Unit))(_ => F.map(F.sleep(1.minute))(_ => None))
        for
          fiber <- F.start(S.foldChunks(rows, 1, 0)((_, _) => F.pure(0)))
          _     <- eventually(opened.get == round)
          _     <- fiber.cancel
          _     <- eventually(closed.get == round)
        yield ()

      for
        _ <- run(canceling(F.fromCompletableFuture(CompletableFuture.supplyAsync(() => open())), 1))
        _ <- run(canceling(F.map(F.fromCompletableFuture(CompletableFuture.supplyAsync(() => open())))(identity), 2))
        _ <- run(canceling(F.map(F.blocking(open()))(identity), 3))
      yield closed.get shouldBe 3
    }

    "keep opened and closed equal wherever a cancellation lands" in {
      val opened = AtomicInteger(0)
      val closed = AtomicInteger(0)
      val rows   =
        S.unfoldChunks[Int, Int](F.map(F.blocking(opened.incrementAndGet()))(identity))((_, _) => F.delay(closed.incrementAndGet(): Unit)) { _ =>
          F.map(F.sleep(1.minute))(_ => None)
        }
      for _ <- run(
                 F.foreach(1 to 1000) { n =>
                   for
                     fiber <- F.start(S.foldChunks(rows, 1, 0)((_, _) => F.pure(0)))
                     _     <- F.whenA(n % 3 == 0)(F.sleep(1.milli))
                     _     <- F.whenA(n % 3 == 1)(F.delay(Thread.`yield`()))
                     _     <- fiber.cancel
                   yield ()
                 }.flatMap(_ => eventually(opened.get == closed.get))
               )
      yield
        opened.get should be > 0
        closed.get shouldBe opened.get
    }
  }
