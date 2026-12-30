package bridge4s.behavior

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.concurrent.Future

import org.scalatest.compatible.Assertion
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers

import bridge4s.{Effect, ExitCase}

abstract class EffectBehavior[F[*]](using F: Effect[F]) extends AsyncWordSpec, Matchers:

  protected def run[A](fa: F[A]): Future[A]

  protected val steps: Int = 200000

  protected final class Boom(name: String = "boom") extends RuntimeException(name)

  protected def failsWith[A](fa: F[A], error: Throwable): Future[Assertion] =
    run(F.attempt(F.void(fa))).map(_ shouldBe Left(error))

  "An effect" should {
    "run nothing until it is run itself" in {
      val ran     = AtomicInteger(0)
      val program = F.flatMap(F.delay(ran.incrementAndGet()))(_ => F.suspend(F.delay(ran.incrementAndGet())))
      ran.get shouldBe 0
      for
        first  <- run(program)
        second <- run(program)
      yield (first, second) shouldBe (2, 4)
    }

    "call no function given to it until it runs, whatever it starts from" in {
      val boom  = Boom()
      val calls = AtomicInteger(0)

      def call: F[Int] = F.pure(calls.incrementAndGet())

      val programs = List[F[Int]](
        F.map(F.pure(1))(_ => calls.incrementAndGet()),
        F.flatMap(F.pure(1))(_ => call),
        F.flatMap(F.map(F.pure(1))(_ + 1))(_ => call),
        F.handleErrorWith(F.raiseError[Int](boom))(_ => call),
        F.flatMap(F.attempt(F.raiseError[Int](boom)))(_ => call),
        F.flatMap(F.guaranteeCase(F.pure(1))(_ => F.void(call)))(_ => F.pure(1)),
        F.bracketCase(F.pure(1))(_ => call)((_, _) => F.unit),
        F.tailRecM(1)(_ => F.map(call)(Right(_))),
        F.map(F.whenA(true)(F.void(call)))(_ => 1),
        F.map(F.foreach(List(1))(_ => F.void(call)))(_ => 1),
      )

      calls.get shouldBe 0
      for
        _ <- programs.foldLeft(Future.unit)((before, program) => before.flatMap(_ => run(program)).map(_ => ()))
        _ <- programs.foldLeft(Future.unit)((before, program) => before.flatMap(_ => run(program)).map(_ => ()))
      yield calls.get shouldBe programs.size * 2
    }

    "raise what a function given to it throws" in {
      val boom      = Boom()
      val unmatched = MatchError("a handler that is not total")
      for
        _ <- failsWith(F.delay(throw boom), boom)
        _ <- failsWith(F.suspend(throw boom), boom)
        _ <- failsWith(F.map(F.pure(1))(_ => throw boom), boom)
        _ <- failsWith(F.flatMap(F.pure(1))(_ => throw boom), boom)
        _ <- failsWith(F.handleErrorWith(F.raiseError[Int](Boom("first")))(_ => throw boom), boom)
        _ <- failsWith(F.handleErrorWith(F.raiseError[Int](Boom("first")))(_ => throw unmatched), unmatched)
        _ <- failsWith(F.bracketCase(F.pure(1))(_ => throw boom)((_, _) => F.unit), boom)
        _ <- failsWith(F.tailRecM[Int, Int](1)(_ => throw boom), boom)
        r <- failsWith(F.fromEither(Left(boom)), boom)
      yield r
    }

    "recover from an error and leave a value alone" in {
      for
        recovered <- run(F.handleErrorWith(F.raiseError[Int](Boom()))(_ => F.pure(2)))
        untouched <- run(F.handleErrorWith(F.pure(1))(_ => F.pure(2)))
      yield (recovered, untouched) shouldBe (2, 1)
    }

    "recover with a partial function from the errors it covers, and keep the others" in {
      val boom  = Boom()
      val other = IllegalStateException("other")

      def recovering(fa: F[Int]): F[Int] = F.recoverWith(fa) { case _: IllegalStateException => F.pure(2) }

      for
        recovered <- run(recovering(F.raiseError(other)))
        untouched <- run(recovering(F.pure(1)))
        _         <- failsWith(recovering(F.raiseError(boom)), boom)
        _         <- failsWith(F.recoverWith(F.raiseError[Int](other)) { case _: IllegalStateException => throw boom }, boom)
      yield (recovered, untouched) shouldBe (2, 1)
    }

    "treat null as any other value" in {
      val none: String = null
      val recovered    = AtomicInteger(0)
      val released     = AtomicReference(List.empty[(String, ExitCase)])
      for
        handled   <- run(F.handleErrorWith(F.delay(none))(_ => F.delay { recovered.incrementAndGet(): Unit; "recovered" }))
        attempted <- run(F.attempt(F.delay(none)))
        finalized <- run(F.guarantee(F.delay(none))(F.unit))
        used      <- run(F.bracketCase(F.delay(none))(a => F.pure(s"used $a"))((a, exitCase) => F.delay(released.updateAndGet((a, exitCase) :: _): Unit)))
      yield
        (handled, attempted, finalized, used) shouldBe (none, Right(none), none, "used null")
        recovered.get shouldBe 0
        released.get shouldBe List((none, ExitCase.Succeeded))
    }

    "tell a finalizer how the effect ended, once" in {
      val boom  = Boom()
      val seen  = AtomicReference(List.empty[ExitCase])
      val watch = (exitCase: ExitCase) => F.delay(seen.updateAndGet(exitCase :: _): Unit)
      for
        value <- run(F.guaranteeCase(F.pure(1))(watch))
        _     <- failsWith(F.guaranteeCase(F.raiseError(boom))(watch), boom)
        _     <- failsWith(F.guaranteeCase(F.delay(throw boom))(watch), boom)
      yield
        value shouldBe 1
        seen.get shouldBe List(ExitCase.Errored(boom), ExitCase.Errored(boom), ExitCase.Succeeded)
    }

    "raise the failure of a finalizer after a success, and add it to the error after a failure" in {
      val boom   = Boom()
      val broken = Boom("finalizer")
      for
        _ <- failsWith(F.guaranteeCase(F.pure(1))(_ => F.raiseError(broken)), broken)
        _ <- failsWith(F.guaranteeCase(F.pure(1))(_ => throw broken), broken)
        _ <- failsWith(F.guaranteeCase(F.raiseError(boom))(_ => F.raiseError(broken)), boom)
        _ <- failsWith(F.guaranteeCase(F.raiseError(boom))(_ => F.raiseError(boom)), boom)
      yield boom.getSuppressed.toList shouldBe List(broken)
    }

    "release what it acquired, and nothing when the acquisition failed" in {
      val boom     = Boom()
      val released = AtomicReference(List.empty[(Int, ExitCase)])
      val release  = (a: Int, exitCase: ExitCase) => F.delay(released.updateAndGet((a, exitCase) :: _): Unit)
      for
        used <- run(F.bracketCase(F.pure(1))(a => F.pure(a + 1))(release))
        _    <- failsWith(F.bracketCase(F.pure(2))(_ => F.raiseError(boom))(release), boom)
        _    <- failsWith(F.bracketCase(F.pure(3))(_ => throw boom)(release), boom)
        _    <- failsWith(F.bracketCase(F.raiseError[Int](boom))(_ => F.unit)(release), boom)
      yield
        used shouldBe 2
        released.get shouldBe List((3, ExitCase.Errored(boom)), (2, ExitCase.Errored(boom)), (1, ExitCase.Succeeded))
    }

    "call onError only for an error, and add what it raises to that error" in {
      val boom   = Boom()
      val broken = Boom("finalizer")
      val seen   = AtomicReference(List.empty[Throwable])
      val note   = (error: Throwable) => F.delay(seen.updateAndGet(error :: _): Unit)
      for
        value <- run(F.onError(F.pure(1))(note))
        _     <- failsWith(F.onError(F.raiseError(boom))(note), boom)
        _     <- failsWith(F.onError(F.raiseError(boom))(_ => F.raiseError(broken)), boom)
      yield
        value shouldBe 1
        seen.get shouldBe List(boom)
        boom.getSuppressed.toList shouldBe List(broken)
    }

    "loop without growing the stack" in {
      val boom    = Boom()
      val visited = AtomicInteger(0)
      val counted = AtomicInteger(0)
      for
        sum <- run(F.tailRecM[(Int, Long), Long]((steps, 0L)) { case (left, sum) =>
                 if left == 0 then F.pure(Right(sum)) else F.delay(Left((left - 1, sum + left)))
               })
        _   <- run(F.foreach(1 to steps)(n => F.delay(if visited.getAndSet(n) != n - 1 then throw boom)))
        _   <- failsWith(F.forever(F.delay(if counted.incrementAndGet() == steps then throw boom)), boom)
      yield
        sum shouldBe steps.toLong * (steps + 1) / 2
        visited.get shouldBe steps
        counted.get shouldBe steps
    }

    "read the clocks when it runs" in {
      val before = java.time.Instant.now()
      for
        first  <- run(F.monotonic)
        second <- run(F.monotonic)
        now    <- run(F.realTime)
      yield
        second should be >= first
        now.isBefore(before.minusMillis(50)) shouldBe false
        now.isAfter(java.time.Instant.now().plusMillis(50)) shouldBe false
    }
  }
