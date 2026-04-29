package kots.jobs

import cats.effect.kernel.{Deferred, Ref, Temporal}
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
  begun: Map[TaskName, FiniteDuration],
  epochs: Map[TaskName, Long],
) {

  /** Reserves the next start of a paced task; a later start is waited for. */
  def pace(task: TaskName, now: FiniteDuration): (Told, Option[(FiniteDuration, Long)]) =
    limits.rate.get(task).fold((this, Option.empty[(FiniteDuration, Long)])) { rate =>
      val spacing = FiniteDuration((1e9d / (rate max 0.000001d)).toLong max 1L, NANOSECONDS)
      val at = started.get(task).map(_ + spacing).filter(_ > now).getOrElse(now)
      val reserved = copy(started = started.updated(task, at))
      if (at > now) (reserved, Some((at, epoch(task)))) else (reserved.begin(task, at), None)
    }

  /** How many times the rate of this task has changed. */
  def epoch(task: TaskName): Long = epochs.getOrElse(task, 0L)

  /** Records that a paced start of this task has come. */
  def begin(task: TaskName, at: FiniteDuration): Told =
    copy(begun = begun.updated(task, begun.get(task).fold(at)(_ max at)))

  /** Begins a slot whose wait ended, unless the rate changed meanwhile. */
  def arrive(task: TaskName, at: FiniteDuration, epoch: Long): (Told, Boolean) =
    if (this.epoch(task) == epoch) (begin(task, at), true) else (this, false)

  /** A new rate, with the slots reserved under the old one given back. */
  def rated(task: TaskName, perSecond: Option[Double]): Told = {
    val rate = perSecond.fold(limits.rate - task)(value => limits.rate.updated(task, value))
    copy(
      limits = limits.copy(rate = rate),
      started = begun.get(task).fold(started - task)(started.updated(task, _)),
      epochs = epochs.updated(task, epoch(task) + 1),
    )
  }
}

/** The settings a running worker will change when it is told to. */
final class Adjustable[F[_]] private (
  told: Ref[F, Told],
  changed: Ref[F, Deferred[F, Unit]],
  pool: Semaphore[F],
)(implicit F: Temporal[F]) {

  /** Waits until this task may start again, where it was given a rate. */
  def paced(task: TaskName): F[Unit] =
    F.monotonic
      .flatMap(now => told.modify(_.pace(task, now)))
      .flatMap(_.traverse_ { case (at, epoch) => waitFor(task, at, epoch) })

  private def waitFor(task: TaskName, at: FiniteDuration, epoch: Long): F[Unit] =
    (changed.get, told.get).tupled.flatMap { case (signal, held) =>
      if (held.epoch(task) != epoch) paced(task)
      else
        F.monotonic.flatMap(now => F.race(signal.get, F.sleep((at - now) max Duration.Zero))).flatMap {
          case Left(_)  => waitFor(task, at, epoch)
          case Right(_) => told.modify(_.arrive(task, at, epoch)).flatMap(arrived => paced(task).unlessA(arrived))
        }
    }

  def currentLimits: F[Limits] = told.get.map(_.limits)

  def eventsEnabled: F[Boolean] = told.get.map(_.events)

  def poolSize: F[Int] = told.get.map(_.size)

  def enableEvents(enabled: Boolean): F[Unit] = told.update(_.copy(events = enabled))

  def stop: F[Unit] = told.update(_.copy(stopped = true))

  def stopping: F[Boolean] = told.get.map(_.stopped)

  def rateLimit(task: TaskName, perSecond: Option[Double]): F[Unit] =
    F.deferred[Unit].flatMap { next =>
      F.uncancelable(_ =>
        told.update(_.rated(task, perSecond)) *> changed.getAndSet(next).flatMap(_.complete(()).void)
      )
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
    F.uncancelable { poll =>
      told.modify(held => (held.copy(size = wanted), held.size)).flatMap { before =>
        val difference = wanted - before
        if (difference > 0) pool.releaseN(difference.toLong)
        else if (difference < 0)
          F.onCancel(poll(pool.acquireN(-difference.toLong)), told.update(held => held.copy(size = held.size - difference)))
        else F.unit
      }
    }
  }

  /** Runs one job within the bound the worker has been told to keep. */
  def within[A](work: F[A]): F[A] = pool.permit.use(_ => work)
}

object Adjustable {

  def create[F[_]: Temporal](fibers: Int): F[Adjustable[F]] =
    (
      Ref.of[F, Told](Told(Limits.none, events = true, stopped = false, fibers max 1, Map.empty, Map.empty, Map.empty)),
      Deferred[F, Unit].flatMap(Ref.of[F, Deferred[F, Unit]](_)),
      Semaphore[F]((fibers max 1).toLong),
    ).mapN(new Adjustable(_, _, _))
}
