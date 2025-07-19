package kots.jobs

import cats.effect.kernel.{Ref, Temporal}
import kots.messaging.mem.MemBroker
import kots.messaging.{Backoff, Broker, ConsumerSettings, Destination, Entropy}

/** A broker with nothing in it, for a case that only needs somewhere to put
  * a message and take it back. */
object Noop {

  val destination: Destination = Destination("noop")

  val settings: ConsumerSettings = ConsumerSettings.default.withBackoff(Backoff.none)

  def broker[F[_]: Ref.Make](implicit F: Temporal[F]): F[Broker[F, Array[Byte]]] =
    MemBroker.create[F, Array[Byte]](Entropy.const[F](0.5d))
}
