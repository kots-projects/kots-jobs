package kots.jobs

import cats.MonadThrow
import cats.effect.kernel.Temporal
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging.Decoder

import scala.concurrent.duration.FiniteDuration

/** Raised when a caller waited for a job longer than it agreed to. */
final case class JobNotReady(id: JobId, waited: FiniteDuration)
  extends RuntimeException(s"job ${id.value} was not ready within $waited")

/** Handle on one submitted job: what state it is in and what it produced. */
final class JobResult[F[_], B](
  val id: JobId,
  codec: Decoder[B],
  store: Cache[F, JobId, JobRecord],
)(implicit F: MonadThrow[F]) {

  def record: F[Option[JobRecord]] = Results.read(store, id)

  def state: F[JobState] = Results.state(store, id)

  def ready: F[Boolean] = state.map(_.ready)

  /** The result if the job has finished; a job that failed raises here. */
  def poll: F[Option[B]] =
    record.flatMap {
      case Some(held) if held.state == JobState.Success =>
        F.fromEither(
          held.result
            .toRight(JobDidNotSucceed(id, held.task, held.state, None))
            .flatMap(codec.decode(_).leftMap(_ => JobFailure.Undecodable(held.task)))
        ).map(Some(_))
      case Some(held) if held.state.ready =>
        F.raiseError(JobDidNotSucceed(id, held.task, held.state, held.error))
      case _ => F.pure(None)
    }

  /** Polls until the job is ready or the caller's patience is spent. */
  def await(within: FiniteDuration, every: FiniteDuration)(implicit T: Temporal[F]): F[B] =
    JobResult.awaiting(id, poll, within, every)

  def forget: F[Unit] = Results.forget(store, id)
}

object JobResult {

  private def awaiting[F[_], B](
    id: JobId,
    poll: F[Option[B]],
    within: FiniteDuration,
    every: FiniteDuration,
  )(implicit F: Temporal[F]): F[B] =
    F.monotonic.flatMap { started =>
      def loop: F[B] =
        poll.flatMap {
          case Some(value) => F.pure(value)
          case None =>
            F.monotonic.flatMap { now =>
              if (now - started >= within) F.raiseError[B](JobNotReady(id, within))
              else F.sleep(every) *> loop
            }
        }
      loop
    }
}
