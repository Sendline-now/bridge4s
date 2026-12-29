package bridge4s.internal

import bridge4s.streams.Streamable

object AnyStreamable:

  private type AnyStream[A] = Any

  private val shared: Streamable[AnyStream, Any] = new Streamable[AnyStream, Any] {}

  def apply[S[*], A]: Streamable[S, A] = shared.asInstanceOf[Streamable[S, A]]
