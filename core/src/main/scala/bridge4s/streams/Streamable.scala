package bridge4s.streams

import scala.annotation.implicitNotFound

@implicitNotFound(
  "No bridge4s.streams.Streamable[${S}, ${A}]. Import the instances of the stream you use: bridge4s.Fs2Instances.given, " +
    "bridge4s.ZioStreamsInstances.given, bridge4s.KyoInstances.given, bridge4s.RapidInstances.given or bridge4s.OxInstances.given. " +
    "Kyo derives it from the element type, so that type must be known where the stream is made."
)
trait Streamable[S[*], A]
