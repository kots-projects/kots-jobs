package kots.jobs.security

import cats.effect.kernel.Sync
import cats.syntax.all._
import kots.jobs._
import kots.oauth2.core.KeyId
import kots.oauth2.jose.{Alg, Jwks, Jws}

import java.security.PrivateKey

/** Seals an envelope with the authorization library's signing surface.
  * No primitive is written here (R-12); the seal covers the record as it is
  * stored, headers included (R-17). */
final class JoseSigner[F[_]] private (
  alg: Alg,
  kid: KeyId,
  key: Option[PrivateKey],
  keys: Jwks,
  typ: String,
)(implicit F: Sync[F])
  extends Signer[F] {

  def seal(envelope: JobEnvelope): F[JobEnvelope] =
    key match {
      case None =>
        F.raiseError(JobFailure.SealBroken(envelope.id, "this signer holds no private key"))
      case Some(held) =>
        F.fromEither(
          Jws
            .sign(alg, kid, held, Canonical.of(envelope), typ)
            .leftMap(failure => JobFailure.SealBroken(envelope.id, failure.toString))
        ).map(envelope.sealedWith)
    }

  def verify(envelope: JobEnvelope): F[JobEnvelope] =
    envelope.seal match {
      case None => F.raiseError(JobFailure.Unsealed(envelope.id))
      case Some(compact) =>
        F.fromEither(
          Jws
            .verify(compact, keys, typ)
            .leftMap(failure => JobFailure.SealBroken(envelope.id, failure.toString))
            .flatMap(covered =>
              if (covered == Canonical.of(envelope)) Right(envelope)
              else Left(JobFailure.SealBroken(envelope.id, "the seal covers other contents"))
            )
        )
    }
}

object JoseSigner {

  val jobType: String = "kots-job"

  /** A signer that can seal and verify. */
  def apply[F[_]: Sync](alg: Alg, kid: KeyId, key: PrivateKey, keys: Jwks): Signer[F] =
    new JoseSigner(alg, kid, Some(key), keys, jobType)

  /** A signer that can only verify, which is what a worker needs. */
  def verifying[F[_]: Sync](alg: Alg, kid: KeyId, keys: Jwks): Signer[F] =
    new JoseSigner(alg, kid, None, keys, jobType)
}
