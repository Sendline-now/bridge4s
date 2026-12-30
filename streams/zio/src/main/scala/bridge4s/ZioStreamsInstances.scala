package bridge4s

import zio.stream.ZStream
import zio.{Chunk, Task, ZIO}

import bridge4s.streams.{StreamBridge, Streamable}
import bridge4s.internal.{AnyStreamable, ChunkFold, ChunkSource, ZioExit}

type ZioStream[A] = ZStream[Any, Throwable, A]

trait ZioStreamsInstances extends ZioInstances:
  given taskStreamable: [A] => Streamable[ZioStream, A] = AnyStreamable[ZioStream, A]
  given taskBridge: StreamBridge[Task, ZioStream]       = ZioStreamBridge

object ZioStreamsInstances extends ZioStreamsInstances

private object ZioStreamBridge extends StreamBridge[Task, ZioStream]:
  private given AsyncEffect[Task] = ZioInstances.taskEffect

  def unfoldChunks[R, A](
      acquire: Task[R]
  )(release: (R, ExitCase) => Task[Unit])(pull: R => Task[Option[IndexedSeq[A]]])(using Streamable[ZioStream, A]): ZioStream[A] =
    ZStream
      .acquireReleaseExitWith(acquire.map(ChunkSource(_, release, pull)))((source, exit) => source.close(ZioExit.exitCaseOf(exit)).orDie)
      .flatMap(source => ZStream.unfoldChunkZIO(())(_ => source.next.map(_.map(chunk => (Chunk.fromIterable(chunk), ())))))

  def foldChunks[A, B](elements: ZioStream[A], chunkSize: Int, initial: B)(step: (B, IndexedSeq[A]) => Task[B])(using Streamable[ZioStream, A]): Task[B] =
    ZIO.suspend {
      val folded = ChunkFold(chunkSize, initial)(step)
      elements.runForeachChunk(folded.add) *> folded.finish
    }
