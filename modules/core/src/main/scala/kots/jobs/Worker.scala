package kots.jobs

import cats.MonadThrow
import cats.effect.kernel.Temporal
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging.{Consumer, Envelope, Handling, Semantics, Settlement}

/** Runs the jobs a consumer hands out and records what they produced. */
object Worker {

  /** A job that will never parse is parked; anything else may be tried again. */
  val handling: Handling =
    Handling.default.copy(onError = {
      case _: JobFailure => Settlement.DeadLetter
      case _ => Settlement.Retry
    })

  /** Resolves one received message, runs it and stores its result. */
  def handle[F[_]](registry: Registry[F], results: Cache[F, JobId, Array[Byte]])(
    envelope: Envelope[Array[Byte]]
  )(implicit F: MonadThrow[F]): F[Settlement] =
    for {
      job <- F.fromEither(JobEnvelope.read(envelope))
      task <- F.fromOption(registry.lookup(job.task), JobFailure.UnknownTask(job.task))
      produced <- task(job.args)
      _ <- results.put(job.id, produced)
    } yield Settlement.Done

  /** Takes one job if there is one, runs it and settles it. */
  def step[F[_]](
    consumer: Consumer[F, Array[Byte]],
    registry: Registry[F],
    results: Cache[F, JobId, Array[Byte]],
  )(implicit F: Temporal[F]): F[Option[Envelope[Array[Byte]]]] =
    Semantics.process(consumer, handling)(handle(registry, results))

  /** Takes jobs until the destination is empty. */
  def drain[F[_]](
    consumer: Consumer[F, Array[Byte]],
    registry: Registry[F],
    results: Cache[F, JobId, Array[Byte]],
  )(implicit F: Temporal[F]): F[Int] = {
    def loop(taken: Int): F[Int] =
      step(consumer, registry, results).flatMap {
        case Some(_) => loop(taken + 1)
        case None => F.pure(taken)
      }
    loop(0)
  }
}
