package kots.jobs.stream

import cats.effect.kernel.Temporal
import cats.syntax.all._
import fs2.{Pipe, Stream}
import kots.jobs._
import kots.messaging.Envelope

import scala.concurrent.duration.FiniteDuration

/** The worker's jobs as a stream, and a sink that publishes them. */
object JobStream {

  /** Every job a worker takes, until the stream is stopped. */
  def jobs[F[_]](worker: Worker[F], pollEvery: FiniteDuration)(implicit
    F: Temporal[F]
  ): Stream[F, Envelope[Array[Byte]]] =
    Stream
      .repeatEval(worker.step)
      .evalTap(taken => F.whenA(taken.isEmpty)(F.sleep(pollEvery)))
      .unNone

  /** Every job a worker takes until its destination is empty. */
  def drained[F[_]: Temporal](worker: Worker[F]): Stream[F, Envelope[Array[Byte]]] =
    Stream.repeatEval(worker.step).unNoneTerminate

  /** Publishes what it is given, one job per element, in order. */
  def submitting[F[_], A, B](client: Client[F], task: Task[F, A, B])(implicit
    F: Temporal[F]
  ): Pipe[F, A, JobResult[F, B]] =
    _.evalMap(client.submit(task, _))

  /** The same, with the given bound on how many are in flight at once. */
  def submittingWith[F[_], A, B](client: Client[F], task: Task[F, A, B], bound: Int)(implicit
    F: Temporal[F]
  ): Pipe[F, A, JobResult[F, B]] =
    _.parEvalMap(bound max 1)(client.submit(task, _))
}
