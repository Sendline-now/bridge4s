package bridge4s.examples

import java.nio.file.Path
import java.nio.channels.FileChannel
import java.nio.file.StandardOpenOption.{CREATE, WRITE}

import scala.concurrent.duration.FiniteDuration

import bridge4s.AsyncEffect
import bridge4s.syntax.*

final class Exclusive[F[*]](file: Path, limit: FiniteDuration)(using F: AsyncEffect[F]):
  def apply[A](action: F[A]): F[A] =
    F.bracket(F.blocking(FileChannel.open(file, CREATE, WRITE))) { channel =>
      for
        _     <- F.timeout(F.interruptible(channel.lock()), limit)
        value <- action
      yield value
    }(channel => F.blocking(channel.close()))
