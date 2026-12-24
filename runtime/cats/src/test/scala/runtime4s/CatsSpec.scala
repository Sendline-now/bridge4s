package runtime4s

import scala.concurrent.Future

import cats.effect.{IO, SyncIO}
import cats.effect.unsafe.implicits.global

import runtime4s.CatsInstances.given
import runtime4s.behavior.{AsyncEffectBehavior, EffectBehavior}

final class CatsSpec extends AsyncEffectBehavior[IO]:
  protected def run[A](fa: IO[A]): Future[A] = fa.unsafeToFuture()

final class DelegatingSpec extends AsyncEffectBehavior[IO](using DelegatingEffect(AsyncEffect[IO])):
  protected def run[A](fa: IO[A]): Future[A] = fa.unsafeToFuture()

final class CatsSyncSpec extends EffectBehavior[SyncIO]:
  protected def run[A](fa: SyncIO[A]): Future[A] = Future.fromTry(scala.util.Try(fa.unsafeRunSync()))

  "The instances" should {
    "need Async only for the asynchronous part" in {
      "summon[AsyncEffect[IO]]" should compile
      "summon[Effect[IO]]" should compile
      "summon[AsyncEffect[SyncIO]]" shouldNot compile
    }

    "come through two libraries at once" in {
      """
        import SomeLibrary.CatsInstances.given
        import AnotherLibrary.CatsInstances.given
        summon[AsyncEffect[IO]]
      """ should compile
    }
  }

private object SomeLibrary:
  trait CatsInstances  extends runtime4s.CatsInstances
  object CatsInstances extends CatsInstances

private object AnotherLibrary:
  trait CatsInstances  extends runtime4s.CatsInstances
  object CatsInstances extends CatsInstances
