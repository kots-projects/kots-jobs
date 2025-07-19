package kots.jobs

import cats.Applicative

/** Seals an envelope so a worker can tell it arrived as it was published. */
trait Signer[F[_]] {

  /** The same envelope, with the seal that covers it as it will be stored. */
  def seal(envelope: JobEnvelope): F[JobEnvelope]

  /** The same envelope, or a stated failure if its seal does not hold. */
  def verify(envelope: JobEnvelope): F[JobEnvelope]
}

object Signer {

  /** Seals nothing and accepts anything: for a deployment that wants neither. */
  def none[F[_]](implicit F: Applicative[F]): Signer[F] =
    new Signer[F] {
      def seal(envelope: JobEnvelope): F[JobEnvelope] = F.pure(envelope)
      def verify(envelope: JobEnvelope): F[JobEnvelope] = F.pure(envelope)
    }
}
