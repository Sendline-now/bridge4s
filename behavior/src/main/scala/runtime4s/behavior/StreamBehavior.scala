package runtime4s.behavior

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.concurrent.duration.*

import runtime4s.{AsyncEffect, ExitCase}
import runtime4s.streams.{StreamBridge, Streamable}

abstract class StreamBehavior[F[*], S[*]](using F: AsyncEffect[F], S: StreamBridge[F, S], ints: Streamable[S, Int]) extends AsyncEffectBehavior[F]:

  protected def toList(stream: S[Int]): F[List[Int]]
  protected def take(stream: S[Int], count: Int): F[List[Int]]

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
  }
