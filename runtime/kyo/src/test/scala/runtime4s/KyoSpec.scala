package runtime4s

import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.Future
import scala.concurrent.duration.*

import kyo.{Abort, AllowUnsafe, Duration, KyoApp, Result, Sync}

import runtime4s.KyoInstances.given
import runtime4s.behavior.StreamBehavior
import runtime4s.streams.{StreamBridge, Streamable}

final class KyoSpec extends StreamBehavior[KIO, KStream]:
  private given AllowUnsafe = AllowUnsafe.embrace.danger

  protected def run[A](fa: KIO[A]): Future[A] =
    Future(Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(Duration.fromScala(30.seconds))(fa)))

  protected def toList(stream: KStream[Int]): KIO[List[Int]]                       = stream.run.map(_.toList)
  protected def take(stream: KStream[Int], count: Int): KIO[List[Int]]             = stream.take(count).run.map(_.toList)
  protected def nested(stream: KStream[Int])(f: Int => KStream[Int]): KStream[Int] = stream.flatMap(f)

  "Kyo" should {
    "fail, not panic, when a function given to it throws" in {
      val boom    = Boom()
      val F       = Effect[KIO]
      val thrown  = List[KIO[Int]](F.delay(throw boom), F.suspend(throw boom), F.map(F.pure(1))(_ => throw boom), F.flatMap(F.pure(1))(_ => throw boom))
      val results = thrown.map(effect => run(Abort.run[Throwable](effect)))
      Future.sequence(results).map(_.distinct shouldBe List(Result.Failure(boom)))
    }

    "refuse a Streamable it did not derive when the stream is built" in {
      val foreign = new Streamable[KStream, Int] {}
      val bridge  = StreamBridge[KIO, KStream]
      val built   = List[() => Any](
        () => bridge.unfoldChunks[Unit, Int](())((_, _) => ())(_ => None)(using foreign),
        () => bridge.foldChunks[Int, Int](kyo.Stream.empty[Int], 1, 0)((sum, _) => sum)(using foreign),
      )
      Future(built.map(build => scala.util.Try(build()).failed.map(_.getClass).toOption).distinct shouldBe List(Some(classOf[UnsupportedOperationException])))
    }

    "cancel a future that is being made when a fiber of its own is interrupted" in {
      val F      = AsyncEffect[KIO]
      val future = CompletableFuture[Int]()
      val making = AtomicInteger(0)
      for _ <- run(for
                 fiber <- kyo.Fiber.initUnscoped(F.fromCompletableFuture {
                            making.incrementAndGet(): Unit
                            busy(150.millis)
                            future
                          })
                 _     <- eventually(making.get == 1)
                 _     <- fiber.interrupt
                 _     <- eventually(future.isCancelled)
               yield ())
      yield future.isCancelled shouldBe true
    }
  }
