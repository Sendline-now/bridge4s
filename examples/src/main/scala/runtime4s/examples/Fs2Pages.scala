package runtime4s.examples

import fs2.Stream
import cats.effect.IO

import runtime4s.Fs2Stream

import runtime4s.Fs2Instances.given

object Fs2Pages:
  def names(load: Int => IO[Vector[String]]): Stream[IO, String] =
    Pages[IO, Fs2Stream[IO]].rows(load)
