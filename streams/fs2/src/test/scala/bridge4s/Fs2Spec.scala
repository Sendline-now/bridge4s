package bridge4s

import scala.concurrent.Future

import fs2.Stream
import cats.effect.IO
import cats.effect.unsafe.implicits.global

import bridge4s.Fs2Instances.given
import bridge4s.behavior.StreamBehavior

final class Fs2Spec extends StreamBehavior[IO, CatsStream[IO]]:
  override protected val interruptsOnce: Boolean = false

  protected def run[A](fa: IO[A]): Future[A]                                                = fa.unsafeToFuture()
  protected def toList(stream: Stream[IO, Int]): IO[List[Int]]                              = stream.compile.toList
  protected def take(stream: Stream[IO, Int], count: Int): IO[List[Int]]                    = stream.take(count).compile.toList
  protected def nested(stream: Stream[IO, Int])(f: Int => Stream[IO, Int]): Stream[IO, Int] = stream.flatMap(f)
