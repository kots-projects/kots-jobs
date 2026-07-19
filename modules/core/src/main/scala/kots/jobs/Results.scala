package kots.jobs

import cats.Monad
import cats.syntax.all._
import kots.cache.Cache

/** Reads and writes job records, applying the order states are ranked in. */
object Results {

  /** Records a state only where it outranks what is already there. */
  def record[F[_]: Monad](
    store: Cache[F, JobId, JobRecord],
    next: JobRecord,
  ): F[JobRecord] =
    store.modify(next.id) {
      case Some(current) if !next.state.supersedes(current.state) => (Some(current), current)
      case _ => (Some(next), next)
    }

  def read[F[_]](store: Cache[F, JobId, JobRecord], id: JobId): F[Option[JobRecord]] =
    store.get(id)

  def forget[F[_]](store: Cache[F, JobId, JobRecord], id: JobId): F[Unit] =
    store.remove(id)

  /** The state of a job nothing has been recorded about is pending. */
  def state[F[_]: Monad](store: Cache[F, JobId, JobRecord], id: JobId): F[JobState] =
    read(store, id).map(_.fold[JobState](JobState.Pending)(_.state))
}
