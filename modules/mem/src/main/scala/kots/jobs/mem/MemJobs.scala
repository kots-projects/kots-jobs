package kots.jobs.mem

import cats.effect.kernel.{Ref, Temporal}
import cats.syntax.all._
import kots.cache.mem.MemCache
import kots.cache.{Cache, Expiry}
import kots.jobs.{JobId, JobRecord}
import kots.messaging.mem.MemBroker
import kots.messaging.{Broker, Entropy}

/** The in-process pair: a broker and a result store, no service running. */
object MemJobs {

  type Pair[F[_]] = (Broker[F, Array[Byte]], Cache[F, JobId, JobRecord])

  def create[F[_]: Ref.Make](implicit F: Temporal[F]): F[Pair[F]] =
    create(Entropy.const[F](0.5d), Expiry.none)

  /** The pair with a stated result expiry and a stated jitter source. */
  def create[F[_]: Ref.Make](entropy: Entropy[F], expiry: Expiry)(implicit
    F: Temporal[F]
  ): F[Pair[F]] =
    (
      MemBroker.create[F, Array[Byte]](entropy),
      MemCache.expiring[F, JobId, JobRecord](expiry),
    ).tupled
}
