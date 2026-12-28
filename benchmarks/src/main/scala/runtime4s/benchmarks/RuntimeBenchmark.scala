package runtime4s.benchmarks

import java.util.concurrent.{CompletableFuture, ForkJoinPool, TimeUnit}

import scala.compiletime.uninitialized

import org.openjdk.jmh.annotations.*

import runtime4s.streams.Streamable

object RuntimeBenchmark:
  final val Steps = 1000

  private def laterCompleted(): CompletableFuture[Int] =
    val future = CompletableFuture[Int]()
    ForkJoinPool.commonPool().execute { () =>
      while future.getNumberOfDependents == 0 do Thread.onSpinWait()
      future.complete(1): Unit
    }
    future

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@OperationsPerInvocation(RuntimeBenchmark.Steps)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
class RuntimeBenchmark:
  import RuntimeBenchmark.Steps

  @Param(Array("cats", "cats-native", "zio", "zio-native", "kyo", "kyo-native", "rapid", "rapid-native", "ox", "ox-native"))
  var runtime: String = uninitialized

  private var stack: Stack = uninitialized
  private var count        = 0

  private val numbers = List.range(0, Steps)
  private val chunk   = Vector.range(0, 10)

  @Setup
  def setUp(): Unit = stack = Stack.named(runtime)

  private def repeated(step: (stack: Stack) => stack.F[Unit]): Any =
    val chosen = stack
    chosen.run(chosen.effect.foreach(numbers)(_ => step(chosen)))

  @Benchmark def loop(): Any = repeated(_.effect.unit)

  @Benchmark def delays(): Any = repeated(stack => stack.effect.delay(count += 1))

  @Benchmark def flatMaps(): Any =
    val chosen = stack
    val F      = chosen.effect
    chosen.run(numbers.foldLeft(F.delay(0))((total, _) => F.flatMap(total)(n => F.pure(n + 1))))

  @Benchmark def pureFlatMaps(): Any =
    val chosen = stack
    val F      = chosen.effect
    chosen.run(numbers.foldLeft(F.pure(0))((total, _) => F.flatMap(total)(n => F.pure(n + 1))))

  @Benchmark def maps(): Any =
    val chosen = stack
    val F      = chosen.effect
    chosen.run(numbers.foldLeft(F.delay(0))((total, _) => F.map(total)(_ + 1)))

  @Benchmark def recovers(): Any = repeated { stack =>
    val F = stack.effect
    F.handleErrorWith(F.delay(count += 1))(_ => F.unit)
  }

  @Benchmark def attempts(): Any = repeated { stack =>
    val F = stack.effect
    F.void(F.attempt(F.delay(count += 1)))
  }

  @Benchmark def emptyGuarantees(): Any = repeated { stack =>
    val F = stack.effect
    F.guaranteeCase(F.delay(count += 1))(_ => F.unit)
  }

  @Benchmark def guarantees(): Any = repeated { stack =>
    val F = stack.effect
    F.guaranteeCase(F.delay(count += 1))(_ => F.delay(count -= 1))
  }

  @Benchmark def brackets(): Any = repeated { stack =>
    val F = stack.effect
    F.bracketCase(F.delay(count))(n => F.delay { count = n + 1 })((_, _) => F.delay { count -= 1 })
  }

  @Benchmark def futures(): Any = repeated { stack =>
    val F = stack.effect
    F.void(F.fromCompletableFuture(CompletableFuture.completedFuture(count)))
  }

  @Benchmark def waits(): Any = repeated { stack =>
    val F = stack.effect
    F.void(F.fromCompletableFuture(RuntimeBenchmark.laterCompleted()))
  }

  @Benchmark def uncancelables(): Any = repeated { stack =>
    val F = stack.effect
    F.uncancelable(F.delay(count += 1))
  }

  @Benchmark def chunks(): Any =
    val chosen = stack
    import chosen.{bridge, effect}

    given Streamable[chosen.S, Int] = chosen.streamable

    val source = bridge.unfoldChunks(effect.delay(numbers.iterator))((_, _) => effect.unit) { left =>
      effect.delay(if left.hasNext then {
        left.next(): Unit; Some(chunk)
      } else None)
    }
    chosen.run(bridge.foldChunks(source, 100, 0)((total, more) => effect.pure(total + more.size)))
