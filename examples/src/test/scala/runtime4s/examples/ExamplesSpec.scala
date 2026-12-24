package runtime4s.examples

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicInteger

import scala.util.Using
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import cats.effect.IO
import ox.supervised
import org.scalatest.wordspec.AnyWordSpec
import cats.effect.unsafe.implicits.global
import org.scalatest.matchers.should.Matchers

import runtime4s.Direct

import runtime4s.OxInstances.given

final class ExamplesSpec extends AnyWordSpec, Matchers:
  "The README" should {
    "use complete examples from the compiled sources for every Scala block that is not a build setting" in {
      val cwd      = Path.of("").toAbsolutePath
      val root     = if cwd.endsWith("examples") then cwd.getParent else cwd
      val sources  = Using.resource(Files.list(root.resolve("examples/src/main/scala/runtime4s/examples")))(_.iterator.asScala.toList)
      val snippets = sources.map(p => Files.readString(p).replace("\r", "").stripPrefix("package runtime4s.examples\n\n").trim)
      val parts    = Files.readString(root.resolve("README.md")).replace("\r", "").split("```", -1)
      val blocks   = parts.indices.filter(_ % 2 == 1).map(parts).filter(_.startsWith("scala\n")).map(_.stripPrefix("scala\n").trim)
      parts.length % 2 shouldBe 1
      blocks.filterNot(_.startsWith("libraryDependencies")) should contain theSameElementsAs snippets
    }
  }

  "Retry" should {
    "repeat a failed action on cats-effect until it succeeds" in {
      val calls = AtomicInteger(0)
      val load  = IO(if calls.incrementAndGet() < 3 then throw RuntimeException("not yet") else "page")
      CatsRetry.page(load).unsafeRunSync() shouldBe "page"
      calls.get shouldBe 3
    }

    "repeat plain code on ox until it succeeds" in {
      val calls = AtomicInteger(0)
      OxRetry.page(() => if calls.incrementAndGet() < 3 then throw RuntimeException("not yet") else "page") shouldBe "page"
      calls.get shouldBe 3
    }

    "give up with the last error" in {
      val failed = RuntimeException("never")
      intercept[RuntimeException](supervised(Retry[Direct](attempts = 2, pause = 1.milli)[Int](throw failed))) shouldBe failed
    }
  }

  "Pages" should {
    "stream rows until the first empty page" in {
      val pages = Vector(Vector("a", "b"), Vector("c"))
      Fs2Pages.names(page => IO.pure(pages.lift(page).getOrElse(Vector.empty))).compile.toList.unsafeRunSync() shouldBe List("a", "b", "c")
    }
  }
