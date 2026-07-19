package kots.jobs

import cats.effect.kernel.{Deferred, Ref, Temporal}
import cats.syntax.all._

import scala.concurrent.duration.FiniteDuration

/** One job a worker is holding, and since when. */
final case class RunningJob(id: JobId, task: TaskName, attempt: Int, since: FiniteDuration)

/** What a worker has done since it started. */
final case class WorkerCounts(received: Long, succeeded: Long, failed: Long, revoked: Long)

object WorkerCounts {
  val zero: WorkerCounts = WorkerCounts(0L, 0L, 0L, 0L)
}

private[jobs] final case class Slot[F[_]](job: RunningJob, terminate: Deferred[F, Unit])

/** What a worker is doing, read from its own bookkeeping and not estimated. */
final class WorkerState[F[_]] private (
  reservedRef: Ref[F, Map[JobId, RunningJob]],
  activeRef: Ref[F, Map[JobId, Slot[F]]],
  countsRef: Ref[F, WorkerCounts],
)(implicit F: Temporal[F]) {

  /** Jobs taken from the broker and not yet started. */
  def reserved: F[List[RunningJob]] = reservedRef.get.map(_.values.toList)

  /** Jobs running now. */
  def active: F[List[RunningJob]] = activeRef.get.map(_.values.map(_.job).toList)

  /** Jobs held for a later moment. The broker holds these, so never any. */
  def scheduled: F[List[RunningJob]] = F.pure(Nil)

  def counts: F[WorkerCounts] = countsRef.get

  private[jobs] def reserve(job: JobEnvelope): F[Unit] =
    F.monotonic.flatMap { now =>
      reservedRef.update(_.updated(job.id, RunningJob(job.id, job.task, job.attempt, now))) *>
        countsRef.update(c => c.copy(received = c.received + 1))
    }

  private[jobs] def start(job: JobEnvelope): F[Deferred[F, Unit]] =
    for {
      now <- F.monotonic
      signal <- Deferred[F, Unit]
      running = RunningJob(job.id, job.task, job.attempt, now)
      _ <- reservedRef.update(_ - job.id)
      _ <- activeRef.update(_.updated(job.id, Slot(running, signal)))
    } yield signal

  private[jobs] def finish(job: JobEnvelope, outcome: JobState): F[Unit] =
    reservedRef.update(_ - job.id) *>
      activeRef.update(_ - job.id) *>
      countsRef.update { counts =>
        outcome match {
          case JobState.Success => counts.copy(succeeded = counts.succeeded + 1)
          case JobState.Revoked => counts.copy(revoked = counts.revoked + 1)
          case _ => counts.copy(failed = counts.failed + 1)
        }
      }

  /** Stops a running job if this worker is the one holding it. */
  def terminate(id: JobId): F[Boolean] =
    activeRef.get.flatMap(_.get(id).traverse(_.terminate.complete(()))).map(_.isDefined)
}

object WorkerState {

  def create[F[_]: Temporal]: F[WorkerState[F]] =
    (
      Ref.of[F, Map[JobId, RunningJob]](Map.empty),
      Ref.of[F, Map[JobId, Slot[F]]](Map.empty),
      Ref.of[F, WorkerCounts](WorkerCounts.zero),
    ).mapN(new WorkerState(_, _, _))
}
