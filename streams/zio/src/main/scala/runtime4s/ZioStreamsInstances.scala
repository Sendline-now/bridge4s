package runtime4s

import zio.stream.ZStream
import zio.{Chunk, Task, ZIO}

import runtime4s.streams.{ChunkFold, ChunkSource, StreamBridge, Streamable}

type TaskStream[A] = ZStream[Any, Throwable, A]

trait ZioStreamsInstances extends ZioInstances:
  given taskStreamable: [A] => Streamable[TaskStream, A] = Streamable.instance
  given taskBridge: StreamBridge[Task, TaskStream]       = ZioStreamBridge

object ZioStreamsInstances extends ZioStreamsInstances

private object ZioStreamBridge extends StreamBridge[Task, TaskStream]:
  private given AsyncEffect[Task] = ZioEffect

  def unfoldChunks[R, A](
      acquire: Task[R]
  )(release: (R, ExitCase) => Task[Unit])(pull: R => Task[Option[IndexedSeq[A]]])(using Streamable[TaskStream, A]): TaskStream[A] =
    ZStream
      .acquireReleaseExitWith(acquire.map(ChunkSource(_, release, pull)))((source, exit) => source.close(ZioEffect.exitCaseOf(exit)).orDie)
      .flatMap { source =>
        ZStream.repeatZIOChunkOption {
          source.next.mapError(Some(_)).flatMap {
            case Some(chunk) => ZIO.succeed(Chunk.fromIterable(chunk))
            case None        => ZIO.fail(None)
          }
        }
      }

  def foldChunks[A, B](elements: TaskStream[A], chunkSize: Int, initial: B)(step: (B, IndexedSeq[A]) => Task[B])(using Streamable[TaskStream, A]): Task[B] =
    ZIO.suspend {
      val folded = ChunkFold(chunkSize, initial)(step)
      elements.runForeachChunk(folded.add) *> folded.finish
    }
