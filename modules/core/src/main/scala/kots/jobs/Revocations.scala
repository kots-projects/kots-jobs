package kots.jobs

import cats.Monad
import cats.syntax.all._
import kots.cache.Cache

/** A label a caller puts on a job so a whole branch can be revoked at once. */
final case class Stamp(name: String, value: String)

/** Whether a revoked job that is already running should also be stopped. */
final case class Revocation(terminate: Boolean)

/** What has been revoked, by identity and by stamp, held for a stated time. */
final class Revocations[F[_]] private (
  byId: Cache[F, JobId, Revocation],
  byStamp: Cache[F, Stamp, Revocation],
)(implicit F: Monad[F]) {

  def revoke(id: JobId, terminate: Boolean = false): F[Unit] =
    byId.put(id, Revocation(terminate))

  def revokeStamped(stamp: Stamp, terminate: Boolean = false): F[Unit] =
    byStamp.put(stamp, Revocation(terminate))

  def restore(id: JobId): F[Unit] = byId.remove(id)

  /** The revocation that applies to a job, by its identity or by a stamp. */
  def of(job: JobEnvelope): F[Option[Revocation]] =
    byId.get(job.id).flatMap {
      case found @ Some(_) => F.pure(found)
      case None => job.stamps.toList.collectFirstSomeM(byStamp.get)
    }
}

object Revocations {

  def apply[F[_]: Monad](
    byId: Cache[F, JobId, Revocation],
    byStamp: Cache[F, Stamp, Revocation],
  ): Revocations[F] = new Revocations(byId, byStamp)
}
