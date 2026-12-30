package bridge4s

import java.lang.reflect.{Modifier, Proxy}
import java.util.concurrent.ConcurrentHashMap

import scala.util.Try
import scala.concurrent.Future

import cats.effect.{IO, SyncIO}
import cats.effect.unsafe.implicits.global

import bridge4s.CatsInstances.given
import bridge4s.behavior.{AsyncEffectBehavior, EffectBehavior}

final class CatsSpec extends AsyncEffectBehavior[IO]:
  override protected val interruptsOnce: Boolean = false

  protected def run[A](fa: IO[A]): Future[A] = fa.unsafeToFuture()

final class DelegatingSpec extends AsyncEffectBehavior[IO](using DelegatingEffect(AsyncEffect[IO])):
  override protected val interruptsOnce: Boolean = false

  protected def run[A](fa: IO[A]): Future[A] = fa.unsafeToFuture()

  "A delegating effect" should {
    "pass on every operation, except those that are made of others" in {
      val received   = ConcurrentHashMap.newKeySet[String]()
      val underlying = Proxy
        .newProxyInstance(getClass.getClassLoader, Array(classOf[AsyncEffect[IO]]), (_, method, _) => { received.add(method.getName): Unit; null })
        .asInstanceOf[AsyncEffect[IO]]
      val delegating = DelegatingEffect(underlying)
      val operations = classOf[AsyncEffect[IO]].getMethods.toList.filterNot(method => Modifier.isStatic(method.getModifiers) || method.getName.contains("$"))

      val composed = operations.filterNot { operation =>
        val arguments = operation.getParameterTypes.map(kind => if kind == classOf[Boolean] then Boolean.box(false) else null)
        received.clear()
        Try(operation.invoke(delegating, arguments*)): Unit
        received.contains(operation.getName)
      }

      composed.map(_.getName).toSet shouldBe
        Set("unit", "void", "forever", "whenA", "fromEither", "guarantee", "bracket", "recoverWith", "onError", "foreach", "runFinalizer", "timeout", "timeoutTo")
    }
  }

final class CatsSyncSpec extends EffectBehavior[SyncIO]:
  protected def run[A](fa: SyncIO[A]): Future[A] = Future.fromTry(Try(fa.unsafeRunSync()))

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
  trait CatsInstances  extends bridge4s.CatsInstances
  object CatsInstances extends CatsInstances

private object AnotherLibrary:
  trait CatsInstances  extends bridge4s.CatsInstances
  object CatsInstances extends CatsInstances
