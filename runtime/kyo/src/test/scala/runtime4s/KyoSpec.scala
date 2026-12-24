package runtime4s

import scala.concurrent.Future
import scala.concurrent.duration.*

import kyo.{Abort, AllowUnsafe, Duration, KyoApp, Result, Sync}

import runtime4s.KyoInstances.given
import runtime4s.behavior.StreamBehavior

final class KyoSpec extends StreamBehavior[KIO, KStream]:
  private given AllowUnsafe = AllowUnsafe.embrace.danger

  protected def run[A](fa: KIO[A]): Future[A] =
    Future(Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(Duration.fromScala(30.seconds))(fa)))

  protected def toList(stream: KStream[Int]): KIO[List[Int]]           = stream.run.map(_.toList)
  protected def take(stream: KStream[Int], count: Int): KIO[List[Int]] = stream.take(count).run.map(_.toList)

  "Kyo" should {
    "fail, not panic, when a function given to it throws" in {
      val boom    = Boom()
      val F       = Effect[KIO]
      val thrown  = List[KIO[Int]](F.delay(throw boom), F.suspend(throw boom), F.map(F.pure(1))(_ => throw boom), F.flatMap(F.pure(1))(_ => throw boom))
      val results = thrown.map(effect => run(Abort.run[Throwable](effect)))
      Future.sequence(results).map(_.distinct shouldBe List(Result.Failure(boom)))
    }
  }
