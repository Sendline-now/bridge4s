package bridge4s

import scala.concurrent.Future

import zio.{Cause, Runtime, Task, Unsafe, ZIO}

import bridge4s.ZioInstances.given
import bridge4s.behavior.AsyncEffectBehavior

final class ZioSpec extends AsyncEffectBehavior[Task]:
  override protected val interruptsOnce: Boolean               = false
  override protected val interruptibleMayCancelItself: Boolean = true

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

    "keep a defect that came with a failure" in {
      val read   = Boom("read")
      val close  = Boom("close")
      val F      = Effect[Task]
      val causes = List(Cause.fail(read) ++ Cause.die(close), Cause.fail(read) && Cause.die(close))
      val exits  = causes.flatMap { cause =>
        val task: Task[Int] = ZIO.refailCause(cause)
        List(F.attempt(task).exit, F.handleErrorWith(task)(_ => ZIO.succeed(1)).exit).map(run(_))
      }
      Future.sequence(exits).map(_.map(_.causeOption.map(cause => (cause.failureOption, cause.dieOption)))).map {
        _ shouldBe List.fill(4)(Some((Some(read), Some(close))))
      }
    }

    "recover from a failure that interrupted its siblings" in {
      val boom   = Boom()
      val F      = AsyncEffect[Task]
      val seen   = java.util.concurrent.atomic.AtomicReference[Option[ExitCase]](None)
      val failed = (ZIO.sleep(zio.Duration.fromMillis(20)) *> ZIO.fail(boom)).zipPar(ZIO.never)
      val died   = (ZIO.sleep(zio.Duration.fromMillis(20)) *> ZIO.die(boom)).zipPar(ZIO.never)
      for
        recovered <- run(F.attempt(F.guaranteeCase(failed)(exitCase => ZIO.succeed(seen.set(Some(exitCase))))))
        joined    <- run(F.attempt(F.start(failed).flatMap(_.join)))
        survived  <- run(F.attemptAll(died))
      yield
        List(recovered, joined, survived) shouldBe List.fill(3)(Left(boom))
        seen.get shouldBe Some(ExitCase.Errored(boom))
    }

    "leave what a side of a race forked to the fiber around the race" in {
      val finished = java.util.concurrent.atomic.AtomicInteger(0)
      val forking  = (ZIO.sleep(zio.Duration.fromMillis(100)) *> ZIO.succeed(finished.incrementAndGet())).fork
      for _ <- run(AsyncEffect[Task].race(forking, ZIO.never) *> eventually(finished.get == 1))
      yield finished.get shouldBe 1
    }

    "keep what the winner of a race set in a FiberRef" in {
      val racing = ZIO.scoped(zio.FiberRef.make(0).flatMap(ref => AsyncEffect[Task].race(ref.set(1), ZIO.never) *> ref.get))
      run(racing).map(_ shouldBe 1)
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
