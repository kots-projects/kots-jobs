package kots.jobs

import cats.effect.kernel.{Ref, Temporal}
import cats.effect.std.Semaphore
import cats.syntax.all._

import scala.concurrent.duration._

/** What a task's limits are now, as a running worker has been told them. */
final case class Limits(
  rate: Map[TaskName, Double],
  soft: Map[TaskName, FiniteDuration],
  hard: Map[TaskName, FiniteDuration],
)

object Limits {
  val none: Limits = Limits(Map.empty, Map.empty, Map.empty)
}

/** The settings a running worker will change when it is told to. */
final class Adjustable[F[_]] private (
  private[jobs] val limits: Ref[F, Limits],
  private[jobs] val events: Ref[F, Boolean],
  private[jobs] val stopped: Ref[F, Boolean],
  private[jobs] val pool: Semaphore[F],
  private[jobs] val size: Ref[F, Int],
  private[jobs] val gate: Ref[F, Map[TaskName, FiniteDuration]],
)(implicit F: Temporal[F]) {

  /** Waits until this task may start again, where it was given a rate. */
  def paced(task: TaskName): F[Unit] =
    limits.get.map(_.rate.get(task)).flatMap {
      case None => F.unit
      case Some(rate) =>
        val spacing = FiniteDuration((1e9d / (rate max 0.000001d)).toLong max 1L, NANOSECONDS)
        F.monotonic
          .flatMap(now =>
            gate.modify { held =>
              val at = held.get(task).filter(_ > now).getOrElse(now)
              (held.updated(task, at + spacing), at - now)
            }
          )
          .flatMap(wait => if (wait > Duration.Zero) F.sleep(wait) else F.unit)
    }

  def currentLimits: F[Limits] = limits.get

  def eventsEnabled: F[Boolean] = events.get

  def poolSize: F[Int] = size.get

  def enableEvents(enabled: Boolean): F[Unit] = events.set(enabled)

  def stop: F[Unit] = stopped.set(true)

  def stopping: F[Boolean] = stopped.get

  def rateLimit(task: TaskName, perSecond: Option[Double]): F[Unit] =
    limits.update(held =>
      held.copy(rate = perSecond.fold(held.rate - task)(value => held.rate.updated(task, value)))
    )

  def timeLimit(
    task: TaskName,
    soft: Option[FiniteDuration],
    hard: Option[FiniteDuration],
  ): F[Unit] =
    limits.update(held =>
      held.copy(
        soft = soft.fold(held.soft - task)(value => held.soft.updated(task, value)),
        hard = hard.fold(held.hard - task)(value => held.hard.updated(task, value)),
      )
    )

  /** Grows or shrinks how many jobs may run at once, without a restart. */
  def resize(fibers: Int): F[Unit] = {
    val wanted = fibers max 1
    size.getAndSet(wanted).flatMap { before =>
      val difference = wanted - before
      if (difference > 0) pool.releaseN(difference.toLong)
      else if (difference < 0) pool.acquireN(-difference.toLong)
      else F.unit
    }
  }

  /** Runs one job within the bound the worker has been told to keep. */
  def within[A](work: F[A]): F[A] = pool.permit.use(_ => work)
}

object Adjustable {

  def create[F[_]: Temporal](fibers: Int): F[Adjustable[F]] =
    for {
      limits <- Ref.of[F, Limits](Limits.none)
      events <- Ref.of[F, Boolean](true)
      stopped <- Ref.of[F, Boolean](false)
      size <- Ref.of[F, Int](fibers max 1)
      pool <- Semaphore[F]((fibers max 1).toLong)
      gate <- Ref.of[F, Map[TaskName, FiniteDuration]](Map.empty)
    } yield new Adjustable(limits, events, stopped, pool, size, gate)
}
