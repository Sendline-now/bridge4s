package bridge4s.behavior

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.{CancellationException, CompletableFuture, CompletionException, CountDownLatch, TimeUnit, TimeoutException}

import scala.concurrent.duration.*

import org.scalatest.compatible.Assertion

import bridge4s.syntax.*
import bridge4s.{AsyncEffect, ExitCase, Fiber}

abstract class AsyncEffectBehavior[F[*]](using F: AsyncEffect[F]) extends EffectBehavior[F]:

  protected val stopsWhereUncancelableEnds: Boolean = true
  protected val interruptsOnce: Boolean             = true
  protected val cancelsByInterrupting: Boolean      = false

  protected def interruptibleMayCancelItself: Boolean = cancelsByInterrupting

  protected def eventually(condition: => Boolean): F[Unit] =
    F.tailRecM(1000) { left =>
      if condition then F.pure(Right(()))
      else if left == 0 then F.raiseError(IllegalStateException("the condition did not come true"))
      else F.map(F.sleep(5.millis))(_ => Left(left - 1))
    }

  protected final def busy(duration: FiniteDuration): Unit =
    val until = System.nanoTime + duration.toNanos
    while System.nanoTime < until do Thread.onSpinWait()

  private def note(steps: AtomicReference[List[String]], step: String): Unit = steps.updateAndGet(step :: _): Unit

  private def closedEarly(call: (=> Unit) => F[Unit], cancels: Boolean): F[Boolean] =
    F.suspend {
      val entered = CompletableFuture[Unit]()
      val ended   = AtomicBoolean(false)
      val early   = AtomicBoolean(false)

      val read = call {
        entered.complete(()): Unit
        try Thread.sleep(150)
        finally
          busy(100.millis)
          ended.set(true)
      }

      val ready  = eventually(entered.isDone)
      val other  = if cancels then F.sleep(1.minute) else ready
      val racing = F.bracket(F.unit)(_ => F.void(F.race(read, other)))(_ => F.delay(early.set(!ended.get)))
      val done   = if cancels then F.start(racing).flatMap(fiber => ready.flatMap(_ => fiber.cancel)) else racing

      F.map(done)(_ => early.get)
    }

  "An asynchronous effect" should {
    "sleep for the time given" in {
      for elapsed <- run(for
                       before <- F.monotonic
                       _      <- F.sleep(50.millis)
                       after  <- F.monotonic
                     yield after - before)
      yield elapsed should be >= 45.millis
    }

    "sleep for a duration shorter than a millisecond" in {
      for elapsed <- run(for
                       before <- F.monotonic
                       _      <- F.foreach(1 to 40)(_ => F.sleep(500.micros))
                       after  <- F.monotonic
                     yield after - before)
      yield elapsed should be >= 18.millis
    }

    "not sleep for a duration of zero or less" in {
      for elapsed <- run(for
                       before <- F.monotonic
                       _      <- F.sleep(Duration.Zero)
                       _      <- F.sleep((-1).minute)
                       after  <- F.monotonic
                     yield after - before)
      yield elapsed should be < 5.seconds
    }

    "treat null as any other value of a future, a call, a fiber and a race" in {
      val none: String = null
      for
        completed <- run(F.fromCompletableFuture(CompletableFuture.runAsync(() => ())))
        called    <- run(F.interruptible(none))
        shielded  <- run(F.uncancelable(F.delay(none)))
        joined    <- run(F.start(F.delay(none)).flatMap(_.join))
        won       <- run(F.race(F.delay(none), F.sleep(1.minute)))
      yield (Option(completed), called, shielded, joined, won) shouldBe (None, none, none, none, Left(none))
    }

    "create a future when it runs and take its value" in {
      val created = AtomicInteger(0)
      val program = F.fromCompletableFuture(CompletableFuture.supplyAsync(() => created.incrementAndGet()))
      created.get shouldBe 0
      for
        first  <- run(program)
        second <- run(program)
      yield (first, second) shouldBe (1, 2)
    }

    "raise the cause of a failed future, without a wrapper" in {
      val boom    = Boom()
      val wrapped = CompletableFuture.failedFuture[Int](CompletionException(CompletionException(boom)))
      for
        _        <- failsWith(F.fromCompletableFuture(CompletableFuture.failedFuture[Int](boom)), boom)
        _        <- failsWith(F.fromCompletableFuture(CompletableFuture.supplyAsync[Int](() => throw boom)), boom)
        _        <- failsWith(F.fromCompletableFuture(wrapped), boom)
        _        <- failsWith(F.fromCompletableFuture[Int](throw boom), boom)
        canceled <- run(F.attempt(F.fromCompletableFuture {
                      val future = CompletableFuture[Int]()
                      future.cancel(true)
                      future
                    }))
      yield canceled.left.map(_.getClass) shouldBe Left(classOf[CancellationException])
    }

    "raise the CancellationException a future was completed with" in {
      val mine = CancellationException("mine")
      failsWith(F.fromCompletableFuture(CompletableFuture.failedFuture[Int](mine)), mine)
    }

    "join the value and the error of a fiber" in {
      val boom = Boom()
      for
        value <- run(F.start(F.map(F.sleep(20.millis))(_ => 1)).flatMap(_.join))
        _     <- failsWith(F.start(F.raiseError[Int](boom)).flatMap(_.join), boom)
        after <- run(for
                   fiber  <- F.start(F.pure(1))
                   _      <- F.sleep(20.millis)
                   _      <- fiber.cancel
                   joined <- fiber.join
                 yield joined)
      yield (value, after) shouldBe (1, 1)
    }

    "report a canceled fiber to whoever joins it" in {
      for joined <- run(for
                      fiber  <- F.start(F.sleep(1.minute))
                      _      <- F.sleep(20.millis)
                      _      <- fiber.cancel
                      joined <- F.attempt(fiber.join)
                    yield joined)
      yield joined.left.map(_.getClass) shouldBe Left(classOf[CancellationException])
    }

    "keep a detached fiber running after the effect that started it" in {
      val finished = AtomicReference(List.empty[String])
      val slow     = F.map(F.sleep(200.millis))(_ => note(finished, "slow"))
      for
        fiber <- run(F.startDetached(slow))
        _     <- run(eventually(finished.get.nonEmpty))
        _     <- run(fiber.join)
      yield finished.get shouldBe List("slow")
    }

    "join, fail and cancel a detached fiber like any other, with the fibers it started still at work" in {
      val steps  = AtomicReference(List.empty[String])
      val boom   = IllegalStateException("boom")
      val never  = F.sleep(1.hour)
      val worker = F.guarantee(F.map(F.sleep(200.millis))(_ => note(steps, "worker done")))(F.unit)
      val ending = F.flatMap(F.start(worker))(fiber => F.guarantee(F.flatMap(F.delay(note(steps, "running")))(_ => never))(fiber.join))
      run {
        for
          joined   <- F.flatMap(F.startDetached(F.pure(42)))(_.join)
          failed   <- F.flatMap(F.startDetached(F.raiseError[Int](boom)))(fiber => F.attempt(fiber.join))
          fiber    <- F.startDetached(ending)
          _        <- eventually(steps.get.nonEmpty)
          _        <- fiber.cancel
          canceled <- F.attempt(fiber.join)
        yield
          (joined, failed, steps.get.reverse) shouldBe (42, Left(boom), List("running", "worker done"))
          canceled.left.map(_.getClass) shouldBe Left(classOf[CancellationException])
      }
    }

    "wait for the finalizers when it cancels a fiber" in {
      val seen = AtomicReference(List.empty[ExitCase])
      for _ <- run(for
                 fiber <- F.start(F.guaranteeCase(F.sleep(1.minute))(exitCase => F.map(F.sleep(100.millis))(_ => seen.updateAndGet(exitCase :: _): Unit)))
                 _     <- F.sleep(50.millis)
                 _     <- fiber.cancel
               yield ())
      yield seen.get shouldBe List(ExitCase.Canceled)
    }

    "wait for the finalizers also when whoever canceled the fiber first was canceled" in {
      val finalized = AtomicBoolean(false)
      for seen <- run(for
                    fiber <- F.start(F.guarantee(F.sleep(1.minute))(F.map(F.sleep(400.millis))(_ => finalized.set(true))))
                    _     <- F.sleep(50.millis)
                    first <- F.start(fiber.cancel)
                    _     <- F.sleep(50.millis)
                    other <- F.start(first.cancel)
                    _     <- F.sleep(50.millis)
                    _     <- fiber.cancel
                    seen  <- F.delay(finalized.get)
                    _     <- other.join
                  yield seen)
      yield seen shouldBe true
    }

    "stop a loop that never waits" in {
      val turns   = AtomicInteger(0)
      val turning = F.delay(turns.incrementAndGet(): Unit)
      val loops   = List(F.void(F.forever(turning)), F.foreach(LazyList.from(0))(_ => turning), F.void(F.tailRecM(0)(n => F.map(turning)(_ => Left(n + 1)))))
      for
        _      <- run(F.foreach(loops) { loop =>
                    for
                      fiber <- F.start(loop)
                      _     <- F.sleep(20.millis)
                      _     <- fiber.cancel
                    yield ()
                  })
        after  <- run(F.delay(turns.get))
        later  <- run(F.map(F.sleep(50.millis))(_ => turns.get))
        winner <- run(F.race(F.foreach(LazyList.from(0))(_ => F.unit), F.sleep(20.millis)))
      yield
        later shouldBe after
        winner shouldBe Right(())
    }

    "stop a loop wherever a cancellation lands, and no other loop" in {
      val steady = F.foreach(1 to 5000)(_ => F.unit)
      for ended <- run(F.map(F.foreach(1 to 500) { _ =>
                     for
                       loop  <- F.start(F.forever(F.unit))
                       other <- F.start(steady)
                       _     <- loop.cancel
                       _     <- other.join
                     yield ()
                   })(_ => true))
      yield ended shouldBe true
    }

    "stop more loops that never wait than there are threads" in {
      val loops = Runtime.getRuntime.availableProcessors * 2 + 8
      for stopped <- run(for
                       fibers <- F.tailRecM(List.empty[Fiber[F, Nothing]]) { started =>
                                   if started.size == loops
                                   then F.pure(Right(started))
                                   else F.map(F.start(F.forever(F.unit)))(fiber => Left(fiber :: started))
                                 }
                       _      <- F.sleep(20.millis)
                       _      <- F.foreach(fibers)(_.cancel)
                     yield fibers.size)
      yield stopped shouldBe loops
    }

    "not recover from a cancellation" in {
      val recovered = AtomicInteger(0)
      val note      = F.delay(recovered.incrementAndGet(): Unit)
      for _ <- run(for
                 handled   <- F.start(F.handleErrorWith(F.sleep(1.minute))(_ => note))
                 attempted <- F.start(F.attempt(F.sleep(1.minute)).flatMap(_ => note))
                 all       <- F.start(F.attemptAll(F.sleep(1.minute)).flatMap(_ => note))
                 _         <- F.sleep(50.millis)
                 _         <- handled.cancel
                 _         <- attempted.cancel
                 _         <- all.cancel
                 _         <- F.sleep(20.millis)
               yield ())
      yield recovered.get shouldBe 0
    }

    "finish what is uncancelable" in {
      val finished = AtomicInteger(0)
      for _ <- run(for
                 fiber <- F.start(F.uncancelable(F.map(F.sleep(150.millis))(_ => finished.incrementAndGet(): Unit)).flatMap(_ => F.sleep(1.minute)))
                 _     <- F.sleep(50.millis)
                 _     <- fiber.cancel
               yield ())
      yield finished.get shouldBe 1
    }

    "stop a canceled fiber where an uncancelable part of it ends" in {
      val boom  = Boom()
      val steps = AtomicReference(List.empty[String])

      def slowly(step: String): F[Unit]  = F.map(F.sleep(100.millis))(_ => note(steps, step))
      def quickly(step: String): F[Unit] = F.delay(note(steps, step))

      val parts = List[F[Unit]](
        F.uncancelable(slowly("committed")).flatMap(_ => quickly("published")),
        F.handleErrorWith(F.uncancelable(slowly("failed").flatMap(_ => F.raiseError[Unit](boom))))(_ => quickly("recovered")),
        F.bracket(slowly("acquired"))(_ => quickly("used"))(_ => quickly("released")),
        F.guarantee(F.unit)(slowly("finalized")).flatMap(_ => quickly("continued")),
        F.blocking { Thread.sleep(100); note(steps, "called") }.flatMap(_ => quickly("answered")),
      )

      for _ <- run(F.foreach(parts) { part =>
                 for
                   fiber <- F.start(part)
                   _     <- F.sleep(30.millis)
                   _     <- fiber.cancel
                 yield ()
               })
      yield
        val ends      = List("committed", "failed", "acquired", "released", "finalized", "called")
        val continued = List("published", "recovered", "used", "continued", "answered")
        steps.get.reverse.filterNot(continued.contains) shouldBe ends
        if stopsWhereUncancelableEnds then steps.get.filter(continued.contains) shouldBe Nil else succeed
    }

    "release what it acquires while it is being canceled" in {
      val held = AtomicInteger(0)
      val seen = AtomicReference(List.empty[ExitCase])
      for _ <- run(for
                 fiber <- F.start(
                            F.bracketCase(F.map(F.sleep(150.millis))(_ => held.incrementAndGet()))(_ => F.sleep(1.minute))((_, exitCase) =>
                              F.delay {
                                held.decrementAndGet(): Unit
                                seen.updateAndGet(exitCase :: _): Unit
                              }
                            )
                          )
                 _     <- F.sleep(50.millis)
                 _     <- fiber.cancel
               yield ())
      yield
        held.get shouldBe 0
        seen.get shouldBe List(ExitCase.Canceled)
    }

    "keep acquired and released equal wherever a cancellation lands" in {
      val acquired = AtomicInteger(0)
      val released = AtomicInteger(0)
      val used     =
        F.bracketCase(F.delay(acquired.incrementAndGet()))(_ => F.sleep(1.minute))((_, _) => F.delay(released.incrementAndGet(): Unit))
      for _ <- run(F.foreach(1 to 2000) { n =>
                 for
                   fiber <- F.start(used)
                   _     <- F.whenA(n % 3 == 0)(F.sleep(1.milli))
                   _     <- F.whenA(n % 3 == 1)(F.delay(Thread.`yield`()))
                   _     <- fiber.cancel
                 yield ()
               })
      yield
        acquired.get should be > 0
        released.get shouldBe acquired.get
    }

    "finish a finalizer wherever a cancellation lands in it" in {
      val began     = AtomicInteger(0)
      val ended     = AtomicInteger(0)
      val finalizer =
        for
          _ <- F.delay(began.incrementAndGet())
          _ <- F.sleep(2.millis)
          _ <- F.fromCompletableFuture(CompletableFuture.runAsync(() => Thread.sleep(1)))
          _ <- F.delay(ended.incrementAndGet())
        yield ()
      val inner     = F.guarantee(F.unit)(finalizer)
      val used      = F.bracket(F.unit)(_ => inner)(_ => finalizer)
      for _ <- run(F.foreach(1 to 400) { n =>
                 for
                   fiber <- F.start(used)
                   _     <- F.sleep((n % 10).millis)
                   _     <- fiber.cancel
                   _     <- if began.get == ended.get then F.unit else F.raiseError(IllegalStateException("a finalizer was cut or is still running"))
                 yield ()
               })
      yield
        began.get should be > 0
        ended.get shouldBe began.get
    }

    "race two effects and stop the loser" in {
      val boom    = Boom()
      val stopped = AtomicReference(List.empty[ExitCase])
      val slow    = F.guaranteeCase(F.sleep(1.minute))(exitCase => F.delay(stopped.updateAndGet(exitCase :: _): Unit))
      val quick   = F.map(F.sleep(50.millis))(_ => 1)
      for
        left  <- run(F.race(quick, slow))
        right <- run(F.race(slow, quick))
        _     <- failsWith(F.race(quick.flatMap(_ => F.raiseError[Int](boom)), slow), boom)
        _     <- run(eventually(stopped.get.size == 3))
      yield
        left shouldBe Left(1)
        right shouldBe Right(1)
        stopped.get.distinct shouldBe List(ExitCase.Canceled)
    }

    "close a resource only after the loser of a race has ended" in {
      for
        interrupted <- run(closedEarly(F.interruptible, cancels = false))
        waited      <- run(closedEarly(F.blocking, cancels = false))
      yield (interrupted, waited) shouldBe (false, false)
    }

    "close a resource only after both sides of a canceled race have ended" in {
      for
        interrupted <- run(closedEarly(F.interruptible, cancels = true))
        waited      <- run(closedEarly(F.blocking, cancels = true))
      yield (interrupted, waited) shouldBe (false, false)
    }

    "wait for the finalizers of the loser before a race returns" in {
      val steps = AtomicReference(List.empty[String])
      val slow  = F.guaranteeCase(F.sleep(1.minute))(_ => F.map(F.sleep(100.millis))(_ => note(steps, "loser")))
      for
        _ <- run(F.map(F.race(F.sleep(50.millis), slow))(_ => note(steps, "race")))
        _ <- run(F.map(F.race(slow, F.sleep(50.millis)))(_ => note(steps, "race")))
      yield steps.get.reverse shouldBe List("loser", "race", "loser", "race")
    }

    "stop the loser of a race that is itself uncancelable" in {
      for winner <- run(F.uncancelable(F.race(F.sleep(50.millis), F.sleep(1.minute))))
      yield winner shouldBe Left(())
    }

    "run the finalizers of a canceled fiber from the inside out, one after another" in {
      val steps = AtomicReference(List.empty[String])
      val inner = F.guaranteeCase(F.sleep(1.minute))(_ => F.map(F.sleep(100.millis))(_ => note(steps, "inner")))
      val outer = F.bracketCase(F.unit)(_ => inner)((_, _) => F.delay(note(steps, "outer")))
      for _ <- run(for
                 fiber <- F.start(outer)
                 _     <- F.sleep(50.millis)
                 _     <- fiber.cancel
               yield ())
      yield steps.get.reverse shouldBe List("inner", "outer")
    }

    "leave a fiber running when whoever joins it is canceled" in {
      for value <- run(for
                     fiber  <- F.start(F.map(F.sleep(200.millis))(_ => 1))
                     joiner <- F.start(fiber.join)
                     _      <- F.sleep(50.millis)
                     _      <- joiner.cancel
                     value  <- fiber.join
                   yield value)
      yield value shouldBe 1
    }

    "stop both sides of a race that is canceled" in {
      val stopped = AtomicInteger(0)
      val slow    = F.guaranteeCase(F.sleep(1.minute))(_ => F.delay(stopped.incrementAndGet(): Unit))
      for _ <- run(for
                 fiber <- F.start(F.race(slow, slow))
                 _     <- F.sleep(100.millis)
                 _     <- fiber.cancel
                 _     <- eventually(stopped.get == 2)
               yield ())
      yield stopped.get shouldBe 2
    }

    "cancel the future it waits for" in {
      val future = CompletableFuture[Int]()
      for _ <- run(for
                 fiber <- F.start(F.fromCompletableFuture(future))
                 _     <- F.sleep(50.millis)
                 _     <- fiber.cancel
                 _     <- eventually(future.isCancelled)
               yield ())
      yield future.isCancelled shouldBe true
    }

    "cancel the future when the cancellation comes while it is being made" in {
      val future = CompletableFuture[Int]()
      val making = AtomicInteger(0)
      for _ <- run(for
                 fiber <- F.start(F.fromCompletableFuture {
                            making.incrementAndGet(): Unit
                            busy(150.millis)
                            future
                          })
                 _     <- eventually(making.get == 1)
                 _     <- fiber.cancel
                 _     <- eventually(future.isCancelled)
               yield ())
      yield future.isCancelled shouldBe true
    }

    "leave a race whose loser waits for a future that never comes" in {
      val future = CompletableFuture[Int]()
      for winner <- run(F.race(F.sleep(50.millis), F.fromCompletableFuture(future)))
      yield
        winner shouldBe Left(())
        future.isCancelled shouldBe true
    }

    "drop the error of a finalizer that fails after a cancellation" in {
      val began     = AtomicInteger(0)
      val finalized = AtomicReference(List.empty[ExitCase])
      val waiting   = F.guaranteeCase(F.delay(began.incrementAndGet()).flatMap(_ => F.sleep(1.minute))) { exitCase =>
        finalized.updateAndGet(exitCase :: _): Unit
        F.raiseError(Boom("finalizer"))
      }
      for joined <- run(for
                      fiber  <- F.start(waiting)
                      _      <- eventually(began.get == 1)
                      _      <- fiber.cancel
                      joined <- F.attempt(fiber.join)
                    yield joined)
      yield
        finalized.get shouldBe List(ExitCase.Canceled)
        joined.left.map(_.getClass) shouldBe Left(classOf[CancellationException])
    }

    "return in time, or stop at a timeout and wait for the finalizers" in {
      val finalized = AtomicReference(List.empty[ExitCase])
      val slow      = F.guaranteeCase(F.map(F.sleep(1.minute))(_ => 1)) { exitCase =>
        F.map(F.sleep(50.millis))(_ => finalized.updateAndGet(exitCase :: _): Unit)
      }
      val boom      = Boom()
      for
        inTime   <- run(F.timeout(F.pure(1), 1.minute))
        late     <- run(F.attempt(F.timeout(slow, 20.millis)))
        fallback <- run(F.timeoutTo(slow, 20.millis)(F.pure(2)))
        _        <- failsWith(F.timeout(F.raiseError[Int](boom), 1.minute), boom)
      yield
        (inTime, fallback) shouldBe (1, 2)
        late.left.map(_.getClass) shouldBe Left(classOf[TimeoutException])
        finalized.get shouldBe List(ExitCase.Canceled, ExitCase.Canceled)
    }

    "wait at a timeout for an acquisition that is under way" in {
      val released = AtomicInteger(0)
      val opening  = F.bracket(F.sleep(200.millis))(_ => F.sleep(1.minute))(_ => F.delay(released.incrementAndGet(): Unit))
      for (elapsed, late) <- run(for
                               before <- F.monotonic
                               late   <- F.attempt(F.timeout(opening, 10.millis))
                               after  <- F.monotonic
                             yield (after - before, late))
      yield
        late.isLeft shouldBe true
        elapsed should be >= 190.millis
        released.get shouldBe 1
    }

    "leave a shared future to the others when it waits for a copy" in {
      val shared = CompletableFuture[Int]()
      val began  = AtomicInteger(0)
      for value <- run(for
                     fiber <- F.start(F.fromCompletableFuture {
                                began.incrementAndGet(): Unit
                                shared.copy()
                              })
                     _     <- eventually(began.get == 1)
                     _     <- fiber.cancel
                     _     <- F.delay(shared.complete(1))
                     value <- F.fromCompletableFuture(shared.copy())
                   yield value)
      yield value shouldBe 1
    }

    "make a blocking call when it runs, and take its value and its error" in {
      val boom    = Boom()
      val wrapped = CompletionException(boom)
      val calls   = AtomicInteger(0)
      val one     = F.interruptible(calls.incrementAndGet())
      val other   = F.blocking(calls.incrementAndGet())
      calls.get shouldBe 0
      for
        values <- run(for
                    first  <- one
                    second <- other
                    third  <- one
                  yield (first, second, third))
        _      <- failsWith(F.interruptible[Int](throw boom), boom)
        _      <- failsWith(F.blocking[Int](throw boom), boom)
        _      <- failsWith(F.interruptible[Int](throw wrapped), wrapped)
      yield values shouldBe (1, 2, 3)
    }

    "interrupt an interruptible call that is canceled, and wait for its end" in {
      val began = AtomicInteger(0)
      val steps = AtomicReference(List.empty[String])
      val call  = F.interruptible {
        began.incrementAndGet(): Unit
        try Thread.sleep(60000)
        catch
          case error: InterruptedException =>
            busy(100.millis)
            steps.updateAndGet("interrupted" :: _): Unit
            throw error
      }
      for _ <- run(for
                 fiber <- F.start(F.guaranteeCase(call)(exitCase => F.delay(steps.updateAndGet(exitCase.toString :: _): Unit)))
                 _     <- eventually(began.get == 1)
                 _     <- fiber.cancel
               yield ())
      yield steps.get.reverse shouldBe List("interrupted", "Canceled")
    }

    "interrupt a canceled call once, or until it ends" in {
      val began   = AtomicInteger(0)
      val cleaned = AtomicBoolean(false)
      val call    = F.interruptible {
        began.incrementAndGet(): Unit
        try Thread.sleep(60000)
        catch
          case error: InterruptedException =>
            Thread.sleep(200)
            cleaned.set(true)
            throw error
      }
      for _ <- run(for
                 fiber <- F.start(call)
                 _     <- eventually(began.get == 1)
                 _     <- fiber.cancel
               yield ())
      yield cleaned.get shouldBe interruptsOnce
    }

    "take an InterruptedException of its own for an error, unless the runtime cancels with it" in {
      val own = InterruptedException("own")

      def ending(fa: F[Int]): F[(ExitCase, Throwable)] =
        F.suspend {
          val seen = AtomicReference[ExitCase](ExitCase.Succeeded)
          for
            fiber  <- F.start(F.guaranteeCase(fa)(exitCase => F.delay(seen.set(exitCase))))
            joined <- F.attempt(fiber.join)
          yield (seen.get, joined.left.getOrElse(Boom("a value")))
        }

      def check(ended: (ExitCase, Throwable), canceled: Boolean): Assertion =
        if canceled
        then
          ended._1 shouldBe ExitCase.Canceled
          ended._2 shouldBe a[CancellationException]
        else ended shouldBe (ExitCase.Errored(own), own)

      for
        delayed     <- run(ending(F.delay(throw own)))
        blocked     <- run(ending(F.blocking(throw own)))
        interrupted <- run(ending(F.interruptible(throw own)))
      yield
        check(delayed, cancelsByInterrupting)
        check(blocked, cancelsByInterrupting)
        check(interrupted, interruptibleMayCancelItself)
    }

    "wait for a blocking call that is canceled, without interrupting it" in {
      val began = AtomicInteger(0)
      val ended = AtomicInteger(0)
      for _ <- run(for
                 fiber <- F.start(F.blocking {
                            began.incrementAndGet(): Unit
                            Thread.sleep(150)
                            ended.incrementAndGet(): Unit
                          })
                 _     <- eventually(began.get == 1)
                 _     <- fiber.cancel
               yield ())
      yield ended.get shouldBe 1
    }

    "leave no interruptible call running wherever a cancellation lands" in {
      val began = AtomicInteger(0)
      val ended = AtomicInteger(0)
      val call  = F.interruptible {
        began.incrementAndGet(): Unit
        try Thread.sleep(60000)
        finally ended.incrementAndGet(): Unit
      }
      for _ <- run(F.foreach(1 to 1000) { n =>
                 for
                   fiber <- F.start(call)
                   _     <- F.whenA(n % 3 == 0)(F.sleep(1.milli))
                   _     <- F.whenA(n % 3 == 1)(F.delay(Thread.`yield`()))
                   _     <- fiber.cancel
                   _     <- if began.get == ended.get then F.unit else F.raiseError(IllegalStateException("a call is still running"))
                 yield ()
               })
      yield
        began.get should be > 0
        ended.get shouldBe began.get
    }

    "make more blocking calls at once than there are processors" in {
      val calls   = Runtime.getRuntime.availableProcessors * 4
      val meeting = CountDownLatch(calls)
      val call    = F.interruptible {
        meeting.countDown()
        meeting.await(20, TimeUnit.SECONDS)
      }
      for all <- run(for
                   fibers <- F.tailRecM(List.empty[Fiber[F, Boolean]]) { started =>
                               if started.size == calls
                               then F.pure(Right(started))
                               else F.map(F.start(call))(fiber => Left(fiber :: started))
                             }
                   met    <- F.tailRecM((fibers, true)) {
                               case (Nil, met)           => F.pure(Right(met))
                               case (fiber :: rest, met) => F.map(fiber.join)(joined => Left((rest, met && joined)))
                             }
                 yield met)
      yield all shouldBe true
    }
  }
