package bridge4s.examples

import fs2.Stream
import cats.effect.IO

import bridge4s.Fs2Stream

import bridge4s.Fs2Instances.given

object Fs2Pages:
  def names(load: Int => IO[Vector[String]]): Stream[IO, String] =
    Pages[IO, Fs2Stream[IO]].rows(load)
