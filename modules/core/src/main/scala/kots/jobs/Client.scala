package kots.jobs

import cats.Monad
import cats.syntax.all._
import kots.messaging.Producer

/** Publishes jobs for a worker to run. */
final class Client[F[_]](producer: Producer[F, Array[Byte]], ids: JobIds[F])(implicit
  F: Monad[F]
) {

  /** Publishes one job and returns the identity its result will be under. */
  def submit[A, B](task: Task[F, A, B], value: A): F[JobId] =
    ids.next.flatTap(id => producer.send(JobEnvelope(id, task.name, task.args.encode(value)).message))
}

object Client {

  def apply[F[_]: Monad](producer: Producer[F, Array[Byte]], ids: JobIds[F]): Client[F] =
    new Client(producer, ids)
}
