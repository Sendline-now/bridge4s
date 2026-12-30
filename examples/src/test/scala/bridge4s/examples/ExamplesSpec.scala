package bridge4s.examples

import java.io.IOException
import java.nio.file.{Files, Path}
import java.nio.channels.OverlappingFileLockException
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.util.Using
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import fs2.Stream
import cats.effect.IO
import ox.supervised
import zio.{Runtime, Unsafe, ZIO}
import org.scalatest.wordspec.AnyWordSpec
import cats.effect.unsafe.implicits.global
import org.scalatest.matchers.should.Matchers

import bridge4s.{AsyncEffect, CatsStream, Direct}

import bridge4s.OxInstances.given
import bridge4s.Fs2Instances.given

final class ExamplesSpec extends AnyWordSpec, Matchers:
  "The README and the guides" should {
    "use complete examples from the compiled sources for every Scala block that is not a build setting" in {
      val cwd      = Path.of("").toAbsolutePath
      val root     = if cwd.endsWith("examples") then cwd.getParent else cwd
      val sources  = Using.resource(Files.list(root.resolve("examples/src/main/scala/bridge4s/examples")))(_.iterator.asScala.toList)
      val snippets = sources.map(p => Files.readString(p).replace("\r", "").stripPrefix("package bridge4s.examples\n\n").trim)
      val guides   = Using.resource(Files.list(root.resolve("docs")))(_.iterator.asScala.toList)
      val blocks   = (root.resolve("README.md") :: guides).flatMap { page =>
        val parts = Files.readString(page).replace("\r", "").split("```", -1)
        parts.length % 2 shouldBe 1
        parts.indices.filter(_ % 2 == 1).map(parts).filter(_.startsWith("scala\n")).map(_.stripPrefix("scala\n").trim)
      }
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

    "repeat a failed action on ZIO until it succeeds" in {
      val calls = AtomicInteger(0)
      val load  = ZIO.attempt(if calls.incrementAndGet() < 3 then throw RuntimeException("not yet") else "page")
      Unsafe.unsafe(unsafe ?=> Runtime.default.unsafe.run(ZioRetry.page(load)).getOrThrow()) shouldBe "page"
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

  "Exclusive" should {
    "run an action under the lock of a file, and give the lock back" in {
      val file = Files.createTempFile("bridge4s", ".lock")
      try
        val exclusive = Exclusive[IO](file, limit = 5.seconds)
        exclusive(IO.pure(1)).unsafeRunSync() shouldBe 1
        exclusive(exclusive(IO.pure(2))).attempt.unsafeRunSync().left.map(_.getClass) shouldBe Left(classOf[OverlappingFileLockException])
        supervised(Exclusive[Direct](file, limit = 5.seconds)(3)) shouldBe 3
      finally Files.delete(file)
    }
  }

  "Replicas" should {
    "read from the replica when the primary is slow or its connection fails, and raise any other error" in {
      def read(primary: IO[Int]) = Replicas[IO, Int](primary, replica = IO.pure(2), limit = 50.millis).read.attempt.unsafeRunSync()

      val broken = RuntimeException("not a connection")
      read(IO.pure(1)) shouldBe Right(1)
      read(IO.never) shouldBe Right(2)
      read(IO.raiseError(IOException("reset"))) shouldBe Right(2)
      read(IO.raiseError(broken)) shouldBe Left(broken)
    }
  }

  "Batches" should {
    "write full batches and then the rest" in {
      val sizes = AtomicReference(Vector.empty[Int])
      val rows  = Stream.range(0, 5).covary[IO]
      Batches[IO, CatsStream[IO]](size = 2).write(rows)(batch => IO(sizes.updateAndGet(_ :+ batch.size): Unit)).unsafeRunSync() shouldBe 5
      sizes.get shouldBe Vector(2, 2, 1)
    }
  }

  "NoWaiting" should {
    "move its clock where a sleep would wait" in {
      val F       = NoWaiting[IO](AsyncEffect[IO])
      val calls   = AtomicInteger(0)
      val load    = IO(if calls.incrementAndGet() < 3 then throw RuntimeException("not yet") else "page")
      val program = F.flatMap(Retry[IO](attempts = 3, pause = 1.hour)(using F)(load))(_ => F.monotonic)
      program.unsafeRunSync() shouldBe 2.hours
    }
  }

  "Pages" should {
    "stream rows until the first empty page" in {
      val pages = Vector(Vector("a", "b"), Vector("c"))
      Fs2Pages.names(page => IO.pure(pages.lift(page).getOrElse(Vector.empty))).compile.toList.unsafeRunSync() shouldBe List("a", "b", "c")
    }
  }
