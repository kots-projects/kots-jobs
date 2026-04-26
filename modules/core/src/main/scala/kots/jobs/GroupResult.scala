package kots.jobs

import cats.MonadThrow
import cats.effect.kernel.Temporal
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging.Decoder

import scala.concurrent.duration.FiniteDuration

/** Handle on a group: what each member is doing and what each produced. */
final class GroupResult[F[_], B](
  val ids: List[JobId],
  codec: Decoder[B],
  store: Cache[F, JobId, JobRecord],
)(implicit F: MonadThrow[F]) {

  private def handles: List[JobResult[F, B]] = ids.map(new JobResult(_, codec, store))

  def size: Int = ids.length

  def states: F[List[JobState]] = ids.traverse(Results.state(store, _))

  /** How many members have finished, however they finished. */
  def completedCount: F[Int] = states.map(_.count(_.ready))

  /** Keeps the group's members under a name, so a handle can be rebuilt. */
  def save(groups: Cache[F, String, List[JobId]], under: String): F[Unit] =
    groups.put(under, ids)

  def ready: F[Boolean] = states.map(_.forall(_.ready))

  /** What each member produced, or why it did not, in the group's own order. */
  def outcomes: F[List[Option[Either[JobError, B]]]] =
    ids.traverse(id =>
      Results.read(store, id).map(_.flatMap {
        case held if held.state == JobState.Success =>
          held.result.flatMap(codec.decode(_).toOption).map(Right(_))
        case held if held.state.ready =>
          Some(Left(held.error.getOrElse(JobError(held.state.name, "no reason recorded"))))
        case _ => None
      })
    )

  /** Waits for every member; a member that did not succeed raises here. */
  def join(within: FiniteDuration, every: FiniteDuration)(implicit T: Temporal[F]): F[List[B]] =
    GroupResult.joined(handles, within, every)

  def forget: F[Unit] = ids.traverse_(Results.forget(store, _))
}

object GroupResult {

  private def joined[F[_]: Temporal, B](
    handles: List[JobResult[F, B]],
    within: FiniteDuration,
    every: FiniteDuration,
  ): F[List[B]] =
    handles.traverse(_.await(within, every))

  /** The handle a group was saved under, or nothing if it was not. */
  def restore[F[_]: MonadThrow, B](
    groups: Cache[F, String, List[JobId]],
    under: String,
    codec: Decoder[B],
    store: Cache[F, JobId, JobRecord],
  ): F[Option[GroupResult[F, B]]] =
    groups.get(under).map(_.map(new GroupResult(_, codec, store)))
}
