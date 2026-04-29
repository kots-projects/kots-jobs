package kots.jobs

import cats.Monad
import cats.effect.kernel.Ref
import cats.syntax.all._
import kots.messaging.Consumer

import java.time.Instant

/** The cluster as the event feed alone describes it. */
final case class ClusterState(
  jobs: Map[JobId, JobState],
  tasks: Map[JobId, TaskName],
  workers: Map[String, Instant],
  counts: WorkerCounts,
) {

  def workersPresent: List[String] = workers.keys.toList.sorted

  def stateOf(id: JobId): JobState = jobs.getOrElse(id, JobState.Pending)
}

object ClusterState {
  val empty: ClusterState = ClusterState(Map.empty, Map.empty, Map.empty, WorkerCounts.zero)
}

/** Rebuilds the cluster from its events, and from nothing else. */
final class Monitor[F[_]] private (state: Ref[F, ClusterState])(implicit F: Monad[F]) {

  def snapshot: F[ClusterState] = state.get

  def apply(event: JobEvent): F[Unit] = state.update(Monitor.after(_, event))

  /** Reads events until the destination is empty, and says how many it read. */
  def drain(consumer: Consumer[F, Array[Byte]]): F[Int] = {
    def loop(seen: Int): F[Int] =
      consumer.receive.flatMap {
        case None => F.pure(seen)
        case Some(delivery) =>
          EventCodec.event.decode(delivery.envelope.message.payload) match {
            case Right(event) => apply(event) *> delivery.ack *> loop(seen + 1)
            case Left(_) => delivery.deadLetter *> loop(seen)
          }
      }
    loop(0)
  }
}

object Monitor {

  def create[F[_]: Ref.Make: Monad]: F[Monitor[F]] =
    Ref.of[F, ClusterState](ClusterState.empty).map(new Monitor(_))

  /** How one event changes what is known. States never move backwards. */
  private[jobs] def after(held: ClusterState, event: JobEvent): ClusterState = {
    def job(id: JobId, task: TaskName, state: JobState): ClusterState =
      held.copy(
        jobs = held.jobs.updated(
          id,
          held.jobs.get(id).filterNot(state.supersedes).getOrElse(state),
        ),
        tasks = held.tasks.updated(id, task),
      )

    event match {
      case e: JobEvent.Sent => job(e.id, e.task, JobState.Pending)
      case e: JobEvent.Received =>
        job(e.id, e.task, JobState.Received).copy(
          counts = held.counts.copy(received = held.counts.received + 1)
        )
      case e: JobEvent.Started => job(e.id, e.task, JobState.Started)
      case e: JobEvent.Succeeded =>
        job(e.id, e.task, JobState.Success).copy(
          counts = held.counts.copy(succeeded = held.counts.succeeded + 1)
        )
      case e: JobEvent.Failed =>
        job(e.id, e.task, JobState.Failure).copy(
          counts = held.counts.copy(failed = held.counts.failed + 1)
        )
      case e: JobEvent.Retried => job(e.id, e.task, JobState.Retry)
      case e: JobEvent.Revoked =>
        job(e.id, e.task, JobState.Revoked).copy(
          counts = held.counts.copy(revoked = held.counts.revoked + 1)
        )
      case e: JobEvent.Rejected => job(e.id, e.task, JobState.Rejected)
      case e: JobEvent.WorkerOnline => held.copy(workers = held.workers.updated(e.worker, e.at))
      case e: JobEvent.WorkerHeartbeat => held.copy(workers = held.workers.updated(e.worker, e.at))
      case e: JobEvent.WorkerOffline => held.copy(workers = held.workers - e.worker)
      case _: JobEvent.WorkerFault => held
    }
  }
}
