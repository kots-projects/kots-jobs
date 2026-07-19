package kots.jobs

import cats.effect.kernel.Temporal
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging.Producer

/** Publishes jobs for a worker to run and hands back a result to wait on. */
final class Client[F[_]](
  producer: Producer[F, Array[Byte]],
  ids: JobIds[F],
  store: Cache[F, JobId, JobRecord],
)(implicit F: Temporal[F]) {

  /** Publishes one job under the task's own options. */
  def submit[A, B](task: Task[F, A, B], value: A): F[JobResult[F, B]] =
    submit(task, value, task.options)

  /** Publishes one job and returns the handle its result will appear under. */
  def submit[A, B](task: Task[F, A, B], value: A, options: JobOptions): F[JobResult[F, B]] =
    for {
      id <- ids.next
      now <- F.realTime
      envelope = JobEnvelope(
        id,
        task.name,
        task.args.encode(value),
        options,
        1,
        options.expiresAfter.map(now + _),
      )
      _ <-
        if (options.ignoreResult) F.unit
        else Results.record(store, JobRecord.pending(id, task.name)).void
      _ <- options.countdown.fold(producer.send(envelope.message))(
        producer.sendAfter(envelope.message, _)
      )
    } yield new JobResult(id, task.result, store)
}

object Client {

  def apply[F[_]: Temporal](
    producer: Producer[F, Array[Byte]],
    ids: JobIds[F],
    store: Cache[F, JobId, JobRecord],
  ): Client[F] = new Client(producer, ids, store)
}
