package kots.jobs.mem

import cats.effect.kernel.{Ref, Temporal}
import cats.syntax.all._
import kots.cache.Cache
import kots.cache.mem.MemCache
import kots.jobs.JobId
import kots.messaging.{Broker, Entropy}
import kots.messaging.mem.MemBroker

/** The in-process pair: a broker and a result store, no service running. */
object MemJobs {

  def create[F[_]: Ref.Make](implicit
    F: Temporal[F]
  ): F[(Broker[F, Array[Byte]], Cache[F, JobId, Array[Byte]])] =
    create(Entropy.const[F](0.5d))

  def create[F[_]: Ref.Make](entropy: Entropy[F])(implicit
    F: Temporal[F]
  ): F[(Broker[F, Array[Byte]], Cache[F, JobId, Array[Byte]])] =
    (MemBroker.create[F, Array[Byte]](entropy), MemCache.of[F, JobId, Array[Byte]]).tupled
}
