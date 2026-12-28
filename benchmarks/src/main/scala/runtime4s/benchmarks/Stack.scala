package runtime4s.benchmarks

import java.util.concurrent.CompletableFuture

import cats.effect.IO
import zio.{Runtime, Task, Unsafe}
import cats.effect.kernel.Outcome
import kyo.{AllowUnsafe, KyoApp, Sync}

import runtime4s.streams.{StreamBridge, Streamable}
import runtime4s.{AsyncEffect, DelegatingEffect, Direct, DirectFlow, ExitCase, KIO, KStream}

import cats.effect.unsafe.implicits.given

trait Stack:
  type F[*]
  type S[*]

  def effect: AsyncEffect[F]
  def bridge: StreamBridge[F, S]
  def streamable: Streamable[S, Int]

  def run[A](fa: F[A]): A

object Stack:

  def named(name: String): Stack =
    name match
      case "cats"         => cats(runtime4s.CatsInstances.asyncEffect[IO])
      case "cats-native"  => cats(NativeCats)
      case "zio"          => zio(runtime4s.ZioInstances.taskEffect)
      case "zio-native"   => zio(NativeZio)
      case "kyo"          => kyo(runtime4s.KyoInstances.kyoEffect)
      case "kyo-native"   => kyo(NativeKyo)
      case "rapid"        => rapid(runtime4s.RapidInstances.rapidEffect)
      case "rapid-native" => rapid(NativeRapid)
      case "ox"           => ox(runtime4s.OxInstances.directEffect)
      case "ox-native"    => ox(NativeOx)

  private def cats(instance: AsyncEffect[IO]): Stack = new Stack:
    type F[A] = IO[A]
    type S[A] = fs2.Stream[IO, A]
    val effect: AsyncEffect[F]         = instance
    val bridge: StreamBridge[F, S]     = runtime4s.Fs2Instances.fs2Bridge[IO]
    val streamable: Streamable[S, Int] = runtime4s.Fs2Instances.fs2Streamable[IO, Int]
    def run[A](fa: F[A]): A            = fa.unsafeRunSync()

  private def zio(instance: AsyncEffect[Task]): Stack = new Stack:
    type F[A] = Task[A]
    type S[A] = _root_.zio.stream.ZStream[Any, Throwable, A]
    val effect: AsyncEffect[F]         = instance
    val bridge: StreamBridge[F, S]     = runtime4s.ZioStreamsInstances.taskBridge
    val streamable: Streamable[S, Int] = runtime4s.ZioStreamsInstances.taskStreamable[Int]
    def run[A](fa: F[A]): A            = Unsafe.unsafe(unsafe ?=> Runtime.default.unsafe.run(fa).getOrThrow())

  private def kyo(instance: AsyncEffect[KIO]): Stack = new Stack:
    type F[A] = KIO[A]
    type S[A] = KStream[A]
    val effect: AsyncEffect[F]         = instance
    val bridge: StreamBridge[F, S]     = runtime4s.KyoInstances.kyoBridge
    val streamable: Streamable[S, Int] = runtime4s.KyoInstances.kyoStreamable[Int]
    def run[A](fa: F[A]): A            =
      given AllowUnsafe = AllowUnsafe.embrace.danger
      Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(_root_.kyo.Duration.Infinity)(fa))

  private def rapid(instance: AsyncEffect[_root_.rapid.Task]): Stack = new Stack:
    type F[A] = _root_.rapid.Task[A]
    type S[A] = _root_.rapid.Stream[A]
    val effect: AsyncEffect[F]         = instance
    val bridge: StreamBridge[F, S]     = runtime4s.RapidInstances.rapidBridge
    val streamable: Streamable[S, Int] = runtime4s.RapidInstances.rapidStreamable[Int]
    def run[A](fa: F[A]): A            = onVirtualThread(fa.sync())

  private def ox(instance: AsyncEffect[Direct]): Stack = new Stack:
    type F[A] = Direct[A]
    type S[A] = DirectFlow[A]
    val effect: AsyncEffect[F]         = instance
    val bridge: StreamBridge[F, S]     = runtime4s.OxInstances.flowBridge
    val streamable: Streamable[S, Int] = runtime4s.OxInstances.flowStreamable[Int]
    def run[A](fa: F[A]): A            = onVirtualThread(_root_.ox.supervised(fa))

  private def onVirtualThread[A](body: => A): A =
    val done = CompletableFuture[A]()
    Thread.ofVirtual().start { () =>
      try done.complete(body): Unit
      catch case error: Throwable => done.completeExceptionally(error): Unit
    }: Unit
    done.get()

private object NativeCats extends DelegatingEffect[IO](runtime4s.CatsInstances.asyncEffect[IO]):

  private def exitCaseOf(outcome: Outcome[IO, Throwable, ?]): ExitCase =
    outcome match
      case Outcome.Succeeded(_)   => ExitCase.Succeeded
      case Outcome.Errored(error) => ExitCase.Errored(error)
      case Outcome.Canceled()     => ExitCase.Canceled

  override def fromCompletableFuture[A](future: => CompletableFuture[A]): IO[A] = IO.fromCompletableFuture(IO(future))

  override def guaranteeCase[A](fa: IO[A])(finalizer: ExitCase => IO[Unit]): IO[A] =
    fa.guaranteeCase(outcome => finalizer(exitCaseOf(outcome)))

  override def bracketCase[A, B](acquire: IO[A])(use: A => IO[B])(release: (A, ExitCase) => IO[Unit]): IO[B] =
    acquire.bracketCase(use)((a, outcome) => release(a, exitCaseOf(outcome)))

private object NativeZio extends DelegatingEffect[Task](runtime4s.ZioInstances.taskEffect):

  private def exitCaseOf(exit: _root_.zio.Exit[Throwable, Any]): ExitCase =
    exit match
      case _root_.zio.Exit.Success(_)     => ExitCase.Succeeded
      case _root_.zio.Exit.Failure(cause) => cause.failureOption.fold(ExitCase.Canceled)(ExitCase.Errored(_))

  override def map[A, B](fa: Task[A])(f: A => B): Task[B]                                = fa.map(f)
  override def flatMap[A, B](fa: Task[A])(f: A => Task[B]): Task[B]                      = fa.flatMap(f)
  override def handleErrorWith[A](fa: Task[A])(f: Throwable => Task[A]): Task[A]         = fa.catchAll(f)
  override def fromCompletableFuture[A](future: => CompletableFuture[A]): Task[A]        = _root_.zio.ZIO.fromCompletableFuture(future)
  override def guaranteeCase[A](fa: Task[A])(finalizer: ExitCase => Task[Unit]): Task[A] = fa.onExit(exit => finalizer(exitCaseOf(exit)).orDie)

  override def bracketCase[A, B](acquire: Task[A])(use: A => Task[B])(release: (A, ExitCase) => Task[Unit]): Task[B] =
    _root_.zio.ZIO.acquireReleaseExitWith(acquire)((a: A, exit: _root_.zio.Exit[Throwable, B]) => release(a, exitCaseOf(exit)).orDie)(use)

private object NativeKyo extends DelegatingEffect[KIO](runtime4s.KyoInstances.kyoEffect):
  import _root_.kyo.*

  override def map[A, B](fa: KIO[A])(f: A => B): KIO[B]                               = fa.map(f)
  override def flatMap[A, B](fa: KIO[A])(f: A => KIO[B]): KIO[B]                      = fa.map(f)
  override def handleErrorWith[A](fa: KIO[A])(f: Throwable => KIO[A]): KIO[A]         = Abort.recover[Throwable](f, f)(fa)
  override def fromCompletableFuture[A](future: => CompletableFuture[A]): KIO[A]      = Sync.defer(Async.fromCompletableFuture(future))
  override def uncancelable[A](fa: KIO[A]): KIO[A]                                    = Async.uninterruptible(fa)
  override def guaranteeCase[A](fa: KIO[A])(finalizer: ExitCase => KIO[Unit]): KIO[A] =
    Scope.run(Scope.ensure(finalizer(ExitCase.Succeeded)).andThen(fa))

  override def bracketCase[A, B](acquire: KIO[A])(use: A => KIO[B])(release: (A, ExitCase) => KIO[Unit]): KIO[B] =
    Scope.run(Scope.acquireRelease(acquire)(a => release(a, ExitCase.Succeeded)).map(use))

private object NativeRapid extends DelegatingEffect[_root_.rapid.Task](runtime4s.RapidInstances.rapidEffect):
  import _root_.rapid.Task as RapidTask

  override def uncancelable[A](fa: RapidTask[A]): RapidTask[A]                                          = fa
  override def guaranteeCase[A](fa: RapidTask[A])(finalizer: ExitCase => RapidTask[Unit]): RapidTask[A] =
    fa.guarantee(finalizer(ExitCase.Succeeded))

  override def bracketCase[A, B](acquire: RapidTask[A])(use: A => RapidTask[B])(release: (A, ExitCase) => RapidTask[Unit]): RapidTask[B] =
    acquire.flatMap(a => use(a).guarantee(release(a, ExitCase.Succeeded)))

private object NativeOx extends DelegatingEffect[Direct](runtime4s.OxInstances.directEffect):
  import _root_.ox.uninterruptible

  override def uncancelable[A](fa: Direct[A]): Direct[A]                                       = uninterruptible(fa)
  override def guaranteeCase[A](fa: Direct[A])(finalizer: ExitCase => Direct[Unit]): Direct[A] =
    try fa
    finally uninterruptible(finalizer(ExitCase.Succeeded))

  override def bracketCase[A, B](acquire: Direct[A])(use: A => Direct[B])(release: (A, ExitCase) => Direct[Unit]): Direct[B] =
    val resource: A = acquire
    guaranteeCase[B](use(resource))(exitCase => release(resource, exitCase))
