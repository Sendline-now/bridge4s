package bridge4s.examples

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.*

import bridge4s.{AsyncEffect, DelegatingEffect}

final class NoWaiting[F[*]](underlying: AsyncEffect[F]) extends DelegatingEffect[F](underlying):
  private val now: AtomicReference[FiniteDuration] = AtomicReference(Duration.Zero)

  override def monotonic: F[FiniteDuration]             = delay(now.get)
  override def sleep(duration: FiniteDuration): F[Unit] = delay(now.updateAndGet(_ + duration): Unit)
