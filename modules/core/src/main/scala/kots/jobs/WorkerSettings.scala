package kots.jobs

import scala.concurrent.duration._

/** How many jobs a worker runs at once and how it holds them while it does. */
final case class WorkerSettings(
  concurrency: Int,
  pollEvery: FiniteDuration,
  lease: Option[FiniteDuration],
  drainWithin: Option[FiniteDuration],
  traceFrames: Option[Int],
) {
  /** Waits this long for jobs in flight when released, then cancels them. */
  def drainingWithin(limit: FiniteDuration): WorkerSettings = copy(drainWithin = Some(limit))

  /** Records this many frames of the worker's stack on a failure. */
  def tracing(frames: Int): WorkerSettings = copy(traceFrames = Some(frames max 1))
  def withConcurrency(fibers: Int): WorkerSettings = copy(concurrency = fibers max 1)
  def pollingEvery(interval: FiniteDuration): WorkerSettings = copy(pollEvery = interval)
  def holdingFor(duration: FiniteDuration): WorkerSettings = copy(lease = Some(duration))
}

object WorkerSettings {

  val default: WorkerSettings = WorkerSettings(4, 25.millis, None, None, None)
}
