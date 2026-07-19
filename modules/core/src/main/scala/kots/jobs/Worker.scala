package kots.jobs

import cats.MonadThrow
import cats.effect.kernel.{Ref, Resource, Temporal}
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging.{Consumer, Delivery, Envelope, Handling, Semantics, Settlement}

import scala.concurrent.duration.FiniteDuration

/** Runs the jobs a consumer hands out and records what became of them. */
object Worker {

  /** A job that will never parse is parked; anything else may be tried again. */
  val handling: Handling =
    Handling.default.copy(onError = {
      case _: JobFailure => Settlement.DeadLetter
      case _ => Settlement.Retry
    })

  /** The same, renewing the hold on a job at half the lease while it runs. */
  def handlingFor(settings: WorkerSettings): Handling =
    settings.lease.fold(handling)(lease => handling.renewingEvery(lease / 2))

  /** Resolves one received message, runs it and records its outcome. */
  def handle[F[_]](registry: Registry[F], store: Cache[F, JobId, JobRecord])(
    envelope: Envelope[Array[Byte]]
  )(implicit F: Temporal[F]): F[Settlement] =
    F.fromEither(JobEnvelope.read(envelope)).flatMap(run(_, envelope.attempt, registry, store))

  private def run[F[_]](
    job: JobEnvelope,
    attempt: Int,
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
  )(implicit F: Temporal[F]): F[Settlement] = {
    val work =
      for {
        task <- F.fromOption(registry.lookup(job.task), JobFailure.UnknownTask(job.task))
        running <- F.fromEither(task.prepare(job.args))
        _ <-
          if (job.options.trackStarted)
            write(job, store, JobRecord.at(job.id, job.task, JobState.Started, attempt))
          else F.unit
        produced <- bounded(job, running)
        _ <- write(job, store, JobRecord.succeeded(job.id, job.task, attempt, produced))
      } yield Settlement.Done: Settlement

    work.onError {
      case failure: JobFailure =>
        write(job, store, JobRecord.rejected(job.id, job.task, attempt, JobError.of(failure)))
      case error =>
        write(job, store, JobRecord.failed(job.id, job.task, attempt, JobError.of(error)))
    }
  }

  /** The soft limit lets a job clean up; the hard one stops it outright. */
  private def bounded[F[_]](job: JobEnvelope, work: F[Array[Byte]])(implicit
    F: Temporal[F]
  ): F[Array[Byte]] = {
    def within(effect: F[Array[Byte]], limit: Option[FiniteDuration], raised: FiniteDuration => Throwable) =
      limit.fold(effect)(bound => F.timeoutTo(effect, bound, F.raiseError[Array[Byte]](raised(bound))))

    within(
      within(work, job.options.softTimeLimit, SoftTimeLimitExceeded(job.task, _)),
      job.options.hardTimeLimit,
      TimeLimitExceeded(job.task, _),
    )
  }

  private def write[F[_]](
    job: JobEnvelope,
    store: Cache[F, JobId, JobRecord],
    record: JobRecord,
  )(implicit F: MonadThrow[F]): F[Unit] =
    if (job.options.ignoreResult) F.unit else Results.record(store, record).void

  /** Takes one job if there is one, runs it and settles it as it asked. */
  def step[F[_]](
    consumer: Consumer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
    settings: WorkerSettings = WorkerSettings.default,
  )(implicit F: Temporal[F]): F[Option[Envelope[Array[Byte]]]] =
    consumer.receive.flatMap(_.traverse(settle(_, registry, store, settings)))

  private def settle[F[_]](
    delivery: Delivery[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
    settings: WorkerSettings,
  )(implicit F: Temporal[F]): F[Envelope[Array[Byte]]] = {
    val late = JobEnvelope.read(delivery.envelope).fold(_ => true, _.options.acksLate)
    if (late) Semantics.settleWith(delivery, handlingFor(settings))(handle(registry, store))
    else delivery.ack *> handle(registry, store)(delivery.envelope).attempt.as(delivery.envelope)
  }

  /** Takes jobs until the destination is empty. */
  def drain[F[_]](
    consumer: Consumer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
    settings: WorkerSettings = WorkerSettings.default,
  )(implicit F: Temporal[F]): F[Int] = {
    def loop(taken: Int): F[Int] =
      step(consumer, registry, store, settings).flatMap {
        case Some(_) => loop(taken + 1)
        case None => F.pure(taken)
      }
    loop(0)
  }

  /** Runs jobs until released; a release lets what is in flight finish. */
  def serve[F[_]](
    consumer: Consumer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
    settings: WorkerSettings = WorkerSettings.default,
  )(implicit F: Temporal[F]): Resource[F, Unit] =
    Resource.eval(Ref.of[F, Boolean](true)).flatMap { running =>
      def loop: F[Unit] =
        running.get.flatMap {
          case false => F.unit
          case true =>
            step(consumer, registry, store, settings).flatMap {
              case Some(_) => loop
              case None => F.sleep(settings.pollEvery) *> loop
            }
        }

      Resource
        .make(List.fill(settings.concurrency max 1)(loop).traverse(F.start))(fibers =>
          running.set(false) *> fibers.traverse_(_.join.void)
        )
        .void
    }
}
