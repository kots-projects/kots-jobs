package kots.jobs

import cats.MonadThrow
import cats.effect.kernel.Temporal
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging.{Consumer, Envelope, Handling, Semantics, Settlement}

/** Runs the jobs a consumer hands out and records what became of them. */
object Worker {

  /** A job that will never parse is parked; anything else may be tried again. */
  val handling: Handling =
    Handling.default.copy(onError = {
      case _: JobFailure => Settlement.DeadLetter
      case _ => Settlement.Retry
    })

  /** Resolves one received message, runs it and records its outcome. */
  def handle[F[_]](registry: Registry[F], store: Cache[F, JobId, JobRecord])(
    envelope: Envelope[Array[Byte]]
  )(implicit F: MonadThrow[F]): F[Settlement] =
    F.fromEither(JobEnvelope.read(envelope)).flatMap(run(_, envelope.attempt, registry, store))

  private def run[F[_]](
    job: JobEnvelope,
    attempt: Int,
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
  )(implicit F: MonadThrow[F]): F[Settlement] = {
    val work =
      for {
        task <- F.fromOption(registry.lookup(job.task), JobFailure.UnknownTask(job.task))
        running <- F.fromEither(task.prepare(job.args))
        _ <-
          if (job.options.trackStarted)
            write(job, store, JobRecord.at(job.id, job.task, JobState.Started, attempt))
          else F.unit
        produced <- running
        _ <- write(job, store, JobRecord.succeeded(job.id, job.task, attempt, produced))
      } yield Settlement.Done: Settlement

    work.onError {
      case failure: JobFailure =>
        write(job, store, JobRecord.rejected(job.id, job.task, attempt, JobError.of(failure)))
      case error =>
        write(job, store, JobRecord.failed(job.id, job.task, attempt, JobError.of(error)))
    }
  }

  private def write[F[_]](
    job: JobEnvelope,
    store: Cache[F, JobId, JobRecord],
    record: JobRecord,
  )(implicit F: MonadThrow[F]): F[Unit] =
    if (job.options.ignoreResult) F.unit else Results.record(store, record).void

  /** Takes one job if there is one, runs it and settles it. */
  def step[F[_]](
    consumer: Consumer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
  )(implicit F: Temporal[F]): F[Option[Envelope[Array[Byte]]]] =
    Semantics.process(consumer, handling)(handle(registry, store))

  /** Takes jobs until the destination is empty. */
  def drain[F[_]](
    consumer: Consumer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
  )(implicit F: Temporal[F]): F[Int] = {
    def loop(taken: Int): F[Int] =
      step(consumer, registry, store).flatMap {
        case Some(_) => loop(taken + 1)
        case None => F.pure(taken)
      }
    loop(0)
  }
}
