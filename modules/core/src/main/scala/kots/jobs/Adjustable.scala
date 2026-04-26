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

/** Everything a running worker has been told, read and changed in one step. */
private[jobs] final case class Told(
  limits: Limits,
  events: Boolean,
  stopped: Boolean,
  size: Int,
  started: Map[TaskName, FiniteDuration],
) {

  /** Reserves the next start of a paced task and says how long to wait. */
  def pace(task: TaskName, now: FiniteDuration): (Told, FiniteDuration) =
    limits.rate.get(task).fold((this, Duration.Zero: FiniteDuration)) { rate =>
      val spacing = FiniteDuration((1e9d / (rate max 0.000001d)).toLong max 1L, NANOSECONDS)
      val at = started.get(task).map(_ + spacing).filter(_ > now).getOrElse(now)
      (copy(started = started.updated(task, at)), at - now)
    }
}

/** The settings a running worker will change when it is told to. */
final class Adjustable[F[_]] private (
  told: Ref[F, Told],
  pool: Semaphore[F],
)(implicit F: Temporal[F]) {

  /** Waits until this task may start again, where it was given a rate. */
  def paced(task: TaskName): F[Unit] =
    F.monotonic
      .flatMap(now => told.modify(_.pace(task, now)))
      .flatMap(wait => F.sleep(wait).whenA(wait > Duration.Zero))

  def currentLimits: F[Limits] = told.get.map(_.limits)

  def eventsEnabled: F[Boolean] = told.get.map(_.events)

  def poolSize: F[Int] = told.get.map(_.size)

  def enableEvents(enabled: Boolean): F[Unit] = told.update(_.copy(events = enabled))

  def stop: F[Unit] = told.update(_.copy(stopped = true))

  def stopping: F[Boolean] = told.get.map(_.stopped)

  def rateLimit(task: TaskName, perSecond: Option[Double]): F[Unit] =
    told.update { held =>
      val rate = perSecond.fold(held.limits.rate - task)(value => held.limits.rate.updated(task, value))
      held.copy(limits = held.limits.copy(rate = rate))
    }

  def timeLimit(
    task: TaskName,
    soft: Option[FiniteDuration],
    hard: Option[FiniteDuration],
  ): F[Unit] =
    told.update { held =>
      held.copy(limits =
        held.limits.copy(
          soft = soft.fold(held.limits.soft - task)(value => held.limits.soft.updated(task, value)),
          hard = hard.fold(held.limits.hard - task)(value => held.limits.hard.updated(task, value)),
        )
      )
    }

  /** Grows or shrinks how many jobs may run at once, without a restart. */
  def resize(fibers: Int): F[Unit] = {
    val wanted = fibers max 1
    told.modify(held => (held.copy(size = wanted), held.size)).flatMap { before =>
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
    (
      Ref.of[F, Told](Told(Limits.none, events = true, stopped = false, fibers max 1, Map.empty)),
      Semaphore[F]((fibers max 1).toLong),
    ).mapN(new Adjustable(_, _))
}
