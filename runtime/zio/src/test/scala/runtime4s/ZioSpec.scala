package runtime4s

import scala.concurrent.Future

import zio.{Runtime, Task, Unsafe, ZIO}

import runtime4s.ZioInstances.given
import runtime4s.behavior.AsyncEffectBehavior

final class ZioSpec extends AsyncEffectBehavior[Task]:
  protected def run[A](fa: Task[A]): Future[A] = ZioSpec.run(fa)

  "ZIO" should {
    "keep a defect a defect, unless attemptAll asks for it" in {
      val boom = Boom()
      val F    = Effect[Task]
      for
        exit <- run(F.attempt(ZIO.die(boom)).exit)
        all  <- run(F.attemptAll(ZIO.die(boom)))
      yield
        exit.causeOption.flatMap(_.dieOption) shouldBe Some(boom)
        all shouldBe Left(boom)
    }

    "show a defect to a finalizer as an error" in {
      val boom = Boom()
      val seen = java.util.concurrent.atomic.AtomicReference[Option[ExitCase]](None)
      for _ <- run(Effect[Task].guaranteeCase(ZIO.die(boom))(exitCase => ZIO.succeed(seen.set(Some(exitCase)))).exit)
      yield seen.get shouldBe Some(ExitCase.Errored(boom))
    }

    "fail, not die, when a function given to flatMap or map throws" in {
      val boom = Boom()
      for
        mapped     <- run(Effect[Task].map(ZIO.unit)(_ => throw boom).either)
        flatMapped <- run(Effect[Task].flatMap(ZIO.unit)(_ => throw boom).either)
      yield (mapped, flatMapped) shouldBe (Left(boom), Left(boom))
    }
  }

object ZioSpec:
  def run[A](fa: Task[A]): Future[A] = Unsafe.unsafe { unsafe ?=> Runtime.default.unsafe.runToFuture(fa) }
