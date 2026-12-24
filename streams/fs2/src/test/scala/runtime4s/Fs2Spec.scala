package runtime4s

import scala.concurrent.Future

import fs2.Stream
import cats.effect.IO
import cats.effect.unsafe.implicits.global

import runtime4s.Fs2Instances.given
import runtime4s.behavior.StreamBehavior

final class Fs2Spec extends StreamBehavior[IO, Fs2Stream[IO]]:
  protected def run[A](fa: IO[A]): Future[A]                                                = fa.unsafeToFuture()
  protected def toList(stream: Stream[IO, Int]): IO[List[Int]]                              = stream.compile.toList
  protected def take(stream: Stream[IO, Int], count: Int): IO[List[Int]]                    = stream.take(count).compile.toList
  protected def nested(stream: Stream[IO, Int])(f: Int => Stream[IO, Int]): Stream[IO, Int] = stream.flatMap(f)
