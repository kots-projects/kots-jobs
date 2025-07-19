package kots.jobs

import cats.effect.kernel.{Resource, Temporal}
import cats.syntax.all._
import kots.cache.Cache

import java.time.{Duration, Instant, ZoneId}
import scala.concurrent.duration._

/** A recurring job: what to publish, how often, and under what name. */
final case class Entry[F[_]](name: String, schedule: Schedule, publish: Client[F] => F[Unit])

object Entry {

  /** An entry that publishes one signature on one argument. */
  def of[F[_], A, B](
    name: String,
    schedule: Schedule,
    signature: Signature[F, A, B],
    argument: A,
  )(implicit F: cats.Functor[F]): Entry[F] =
    Entry(name, schedule, client => F.void(client.submit(signature, argument)))
}

/** When an entry last fired, and when it is next due. */
final case class LastRun(at: Instant, dueAt: Instant)

/** Who holds the right to fire the schedule, and until when. */
final case class Lease(holder: String, until: Instant)

/** What a beat does with the ticks it slept through. */
sealed trait CatchUp

object CatchUp {

  /** Fire once for a gap however long, which is what the reference does. */
  case object Once extends CatchUp

  /** Fire nothing for a gap; the next due moment is the next one from now. */
  case object Skip extends CatchUp
}

/** Fires what is due, once across a cluster, and remembers that it did. */
final class Beat[F[_]] private (
  client: Client[F],
  runs: Cache[F, String, LastRun],
  leases: Cache[F, String, Lease],
  zone: ZoneId,
  holder: String,
  settings: BeatSettings,
)(implicit F: Temporal[F]) {

  /** Takes the right to fire, or says who has it. */
  def claim: F[Boolean] =
    F.realTimeInstant.flatMap { now =>
      leases.modify(settings.name) {
        case Some(held) if held.holder != holder && held.until.isAfter(now) => (Some(held), false)
        case _ => (Some(Lease(holder, now.plusMillis(settings.lease.toMillis))), true)
      }
    }

  /** Gives the right up, so another instance need not wait it out. */
  def release: F[Unit] =
    leases.modify(settings.name) {
      case Some(held) if held.holder == holder => (None, ())
      case other => (other, ())
    }

  /** Fires every entry that is due, and records that it did. */
  def tick(entries: List[Entry[F]]): F[List[String]] =
    claim.flatMap {
      case false => F.pure(Nil)
      case true => F.realTimeInstant.flatMap(now => entries.traverseFilter(fire(_, now)))
    }

  /** An entry seen for the first time is due one interval from now, never
    * at once: the reference starts a new entry's clock when it appears. */
  private def fire(entry: Entry[F], now: Instant): F[Option[String]] =
    runs.get(entry.name).flatMap {
      case None => register(entry, now).as(None)
      case Some(held) if held.dueAt.isAfter(now) => F.pure(None)
      case Some(held) =>
        val late = Duration.between(held.dueAt, now).toMillis > settings.tolerance.toMillis
        val publishes = settings.catchUp match {
          case CatchUp.Once => true
          case CatchUp.Skip => !late
        }
        claimed(entry, LastRun(now, following(entry, now)), publishes)
    }

  /** The next due moment is always counted from now, so a gap costs one run
    * at most however long it was. */
  private def following(entry: Entry[F], now: Instant): Instant =
    entry.schedule.next(now, zone).getOrElse(now.plusMillis(settings.every.toMillis max 1L))

  private def register(entry: Entry[F], now: Instant): F[Unit] =
    runs.modify(entry.name) {
      case Some(held) => (Some(held), ())
      case None => (Some(LastRun(now, following(entry, now))), ())
    }

  /** Records the firing before publishing, so a crash repeats nothing. */
  private def claimed(entry: Entry[F], recorded: LastRun, publishes: Boolean): F[Option[String]] =
    runs
      .modify(entry.name) {
        case Some(held) if held.dueAt.isAfter(recorded.at) => (Some(held), false)
        case _ => (Some(recorded), true)
      }
      .flatMap {
        case false => F.pure(None)
        case true if publishes => publish(entry).as(Some(entry.name))
        case true => F.pure(None)
      }

  private def publish(entry: Entry[F]): F[Unit] = entry.publish(client)

  /** Ticks until released, holding the lease while it does. */
  def serve(entries: List[Entry[F]]): Resource[F, Unit] =
    Resource
      .make(F.start((tick(entries) *> F.sleep(settings.every)).foreverM[Unit]))(fiber =>
        fiber.cancel *> release
      )
      .void
}

/** How a beat is named, how long it holds its lease and how often it looks. */
final case class BeatSettings(
  name: String,
  lease: FiniteDuration,
  every: FiniteDuration,
  catchUp: CatchUp,
  tolerance: FiniteDuration,
) {
  def toleratingLateness(by: FiniteDuration): BeatSettings = copy(tolerance = by)
  def holdingFor(duration: FiniteDuration): BeatSettings = copy(lease = duration)
  def looking(interval: FiniteDuration): BeatSettings = copy(every = interval)
  def catchingUp(policy: CatchUp): BeatSettings = copy(catchUp = policy)
}

object BeatSettings {
  val default: BeatSettings =
    BeatSettings("beat", 30.seconds, 1.second, CatchUp.Once, 5.seconds)
}

object Beat {

  def apply[F[_]: Temporal](
    client: Client[F],
    runs: Cache[F, String, LastRun],
    leases: Cache[F, String, Lease],
    zone: ZoneId,
    holder: String,
    settings: BeatSettings = BeatSettings.default,
  ): Beat[F] = new Beat(client, runs, leases, zone, holder, settings)
}
