package runtime4s.internal

final class TimeSlice:
  private var steps = 0
  private var began = System.nanoTime()

  def isOver(): Boolean =
    steps += 1
    steps % TimeSlice.StepsBetweenChecks == 0 && {
      val now    = System.nanoTime()
      val isOver = now - began >= TimeSlice.Nanos
      if isOver then began = now
      isOver
    }

object TimeSlice:
  private val StepsBetweenChecks: Int = 64
  private val Nanos: Long             = 4000000
