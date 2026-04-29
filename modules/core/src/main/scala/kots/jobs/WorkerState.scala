package kots.jobs

import cats.effect.kernel.{Clock, Concurrent, Deferred, Ref}
import cats.syntax.all._

import scala.concurrent.duration.FiniteDuration

/** One job a worker is holding, and since when. */
final case class RunningJob(id: JobId, task: TaskName, attempt: Int, since: FiniteDuration)

/** What a worker has done since it started. */
final case class WorkerCounts(
  received: Long,
  succeeded: Long,
  failed: Long,
  revoked: Long,
  byTask: Map[TaskName, Long],
) {
  def total: Long = succeeded + failed + revoked
}

object WorkerCounts {
  val zero: WorkerCounts = WorkerCounts(0L, 0L, 0L, 0L, Map.empty)
}

/** What a worker says about itself when it is asked. */
final case class WorkerStats(
  counts: WorkerCounts,
  active: Int,
  reserved: Int,
  poolSize: Int,
  runningFor: FiniteDuration,
)

private[jobs] final case class Slot[F[_]](job: RunningJob, terminate: Deferred[F, Unit])

/** The held jobs and counts of a worker, changed in one step. */
private[jobs] final case class Books[F[_]](
  reserved: Map[JobId, RunningJob],
  active: Map[JobId, Slot[F]],
  counts: WorkerCounts,
)

/** What a worker is doing, read from its own bookkeeping and not estimated. */
final class WorkerState[F[_]] private (
  books: Ref[F, Books[F]],
  startedAt: FiniteDuration,
)(implicit F: Concurrent[F], C: Clock[F]) {

  /** Jobs taken from the broker and not yet started. */
  def reserved: F[List[RunningJob]] = books.get.map(_.reserved.values.toList)

  /** Jobs running now. */
  def active: F[List[RunningJob]] = books.get.map(_.active.values.map(_.job).toList)

  /** Jobs held for a later moment. The broker holds these, so never any. */
  def scheduled: F[List[RunningJob]] = F.pure(Nil)

  def counts: F[WorkerCounts] = books.get.map(_.counts)

  /** Everything the reference's own stats command reports that applies here. */
  def stats(poolSize: Int): F[WorkerStats] =
    (books.get, C.monotonic).mapN { (held, now) =>
      WorkerStats(held.counts, held.active.size, held.reserved.size, poolSize, now - startedAt)
    }

  private[jobs] def reserve(job: JobEnvelope): F[Unit] =
    C.monotonic.flatMap { now =>
      books.update { held =>
        val c = held.counts
        held.copy(
          reserved = held.reserved.updated(job.id, RunningJob(job.id, job.task, job.attempt, now)),
          counts = c.copy(
            received = c.received + 1,
            byTask = c.byTask.updated(job.task, c.byTask.getOrElse(job.task, 0L) + 1),
          ),
        )
      }
    }

  private[jobs] def start(job: JobEnvelope): F[Deferred[F, Unit]] =
    for {
      now <- C.monotonic
      signal <- Deferred[F, Unit]
      running = RunningJob(job.id, job.task, job.attempt, now)
      _ <- books.update(held =>
        held.copy(reserved = held.reserved - job.id, active = held.active.updated(job.id, Slot(running, signal)))
      )
    } yield signal

  private[jobs] def finish(job: JobEnvelope, outcome: JobState): F[Unit] =
    books.update { held =>
      val c = held.counts
      val counted = outcome match {
        case JobState.Success => c.copy(succeeded = c.succeeded + 1)
        case JobState.Revoked => c.copy(revoked = c.revoked + 1)
        case _ => c.copy(failed = c.failed + 1)
      }
      Books(held.reserved - job.id, held.active - job.id, counted)
    }

  /** Lets go of a job held but not finished; it was not received after all. */
  private[jobs] def handBack(job: JobEnvelope): F[Unit] =
    books.update { held =>
      if (!held.reserved.contains(job.id) && !held.active.contains(job.id)) held
      else {
        val c = held.counts
        val left = c.byTask.getOrElse(job.task, 0L) - 1
        held.copy(
          reserved = held.reserved - job.id,
          active = held.active - job.id,
          counts = c.copy(
            received = c.received - 1,
            byTask = if (left > 0) c.byTask.updated(job.task, left) else c.byTask - job.task,
          ),
        )
      }
    }

  /** Stops a running job if this worker is the one holding it. */
  def terminate(id: JobId): F[Boolean] =
    books.get.flatMap(_.active.get(id).traverse(_.terminate.complete(()))).map(_.isDefined)
}

object WorkerState {

  def create[F[_]](implicit F: Concurrent[F], C: Clock[F]): F[WorkerState[F]] =
    (Ref.of[F, Books[F]](Books(Map.empty, Map.empty, WorkerCounts.zero)), C.monotonic)
      .mapN(new WorkerState(_, _))
}
