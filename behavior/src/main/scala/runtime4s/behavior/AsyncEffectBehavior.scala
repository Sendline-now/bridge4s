package runtime4s.behavior

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import java.util.concurrent.{CancellationException, CompletableFuture, CompletionException, CountDownLatch, TimeUnit}

import scala.concurrent.duration.*

import runtime4s.{AsyncEffect, ExitCase, Fiber}

abstract class AsyncEffectBehavior[F[*]](using F: AsyncEffect[F]) extends EffectBehavior[F]:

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

    "wait for the finalizers when it cancels a fiber" in {
      val seen = AtomicReference(List.empty[ExitCase])
      for _ <- run(for
                 fiber <- F.start(F.guaranteeCase(F.sleep(1.minute))(exitCase => F.map(F.sleep(100.millis))(_ => seen.updateAndGet(exitCase :: _): Unit)))
                 _     <- F.sleep(50.millis)
                 _     <- fiber.cancel
               yield ())
      yield seen.get shouldBe List(ExitCase.Canceled)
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
