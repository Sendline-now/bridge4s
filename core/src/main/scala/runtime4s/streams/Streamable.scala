package runtime4s.streams

import scala.annotation.implicitNotFound

@implicitNotFound(
  "No runtime4s.streams.Streamable[${S}, ${A}]. Import the instances of the stream you use: runtime4s.Fs2Instances.given, " +
    "runtime4s.ZioStreamsInstances.given, runtime4s.KyoInstances.given, runtime4s.RapidInstances.given or runtime4s.OxInstances.given. " +
    "Kyo derives it from the element type, so that type must be known where the stream is made."
)
trait Streamable[S[*], A]
