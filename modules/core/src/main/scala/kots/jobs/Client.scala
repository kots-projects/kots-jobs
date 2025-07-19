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

  /** Publishes one job under the default options. */
  def submit[A, B](task: Task[F, A, B], value: A): F[JobResult[F, B]] =
    submit(task, value, JobOptions.default)

  /** Publishes one job and returns the handle its result will appear under. */
  def submit[A, B](task: Task[F, A, B], value: A, options: JobOptions): F[JobResult[F, B]] =
    for {
      id <- ids.next
      envelope = JobEnvelope(id, task.name, task.args.encode(value), options)
      _ <-
        if (options.ignoreResult) F.unit
        else Results.record(store, JobRecord.pending(id, task.name)).void
      _ <- producer.send(envelope.message)
    } yield new JobResult(id, task.result, store)
}

object Client {

  def apply[F[_]: Temporal](
    producer: Producer[F, Array[Byte]],
    ids: JobIds[F],
    store: Cache[F, JobId, JobRecord],
  ): Client[F] = new Client(producer, ids, store)
}
