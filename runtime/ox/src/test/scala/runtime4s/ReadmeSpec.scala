package runtime4s

import java.util.concurrent.atomic.AtomicInteger

import scala.concurrent.duration.*

import ox.supervised
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import runtime4s.OxInstances.given

final class ReadmeSpec extends AnyWordSpec, Matchers:

  final class Retry[F[*]](attempts: Int, pause: FiniteDuration)(using F: AsyncEffect[F]):
    def apply[A](action: F[A]): F[A] =
      F.tailRecM(1) { attempt =>
        F.flatMap(F.attempt(action)) {
          case Right(value)                  => F.pure(Right(value))
          case Left(_) if attempt < attempts => F.map(F.sleep(pause))(_ => Left(attempt + 1))
          case Left(error)                   => F.raiseError(error)
        }
      }

  "The library of the README" should {
    "retry plain ox code" in {
      val calls       = AtomicInteger(0)
      def load(): Int = if calls.incrementAndGet() < 3 then throw RuntimeException("not yet") else calls.get
      val page        = supervised(Retry[Direct](attempts = 3, pause = 1.milli)(load()))
      page shouldBe 3
    }

    "give up with the last error" in {
      val failed = RuntimeException("never")
      intercept[RuntimeException](supervised(Retry[Direct](attempts = 2, pause = 1.milli)[Int](throw failed))) shouldBe failed
    }
  }
