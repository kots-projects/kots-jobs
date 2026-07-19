package kots.jobs

import cats.Monad
import cats.effect.kernel.{Resource, Temporal}
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging.Destination

import java.time.Instant
import scala.concurrent.duration.FiniteDuration

/** A worker as the cluster sees it: what it is called and when it last spoke. */
final case class Presence(worker: String, control: Destination, beatingAt: Instant)

/** Who is running, kept in a store that forgets a worker that stops speaking. */
final class Roster[F[_]] private (store: Cache[F, String, Presence])(implicit F: Monad[F]) {

  def announce(presence: Presence): F[Unit] = store.put(presence.worker, presence)

  def leave(worker: String): F[Unit] = store.remove(worker)

  def of(worker: String): F[Option[Presence]] = store.get(worker)

  /** Those still present of the names given; one that has stopped is absent. */
  def present(names: List[String]): F[List[Presence]] = names.traverseFilter(store.get)
}

object Roster {

  def apply[F[_]: Monad](store: Cache[F, String, Presence]): Roster[F] = new Roster(store)

  /** Announces a worker and keeps saying so until released. */
  def announcing[F[_]](
    roster: Roster[F],
    presence: Presence,
    every: FiniteDuration,
  )(implicit F: Temporal[F]): Resource[F, Unit] = {
    val beat =
      F.realTimeInstant.flatMap(now => roster.announce(presence.copy(beatingAt = now)))
    Resource
      .make(beat *> F.start((F.sleep(every) *> beat).foreverM[Unit]))(fiber =>
        fiber.cancel *> roster.leave(presence.worker)
      )
      .void
  }
}
