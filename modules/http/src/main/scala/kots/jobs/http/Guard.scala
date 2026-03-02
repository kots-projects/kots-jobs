package kots.jobs.http

import cats.effect.kernel.{Ref, Sync}
import cats.syntax.all._
import kots.oauth2.jose.{Jwks, Jwt}

import java.time.Instant

/** A right a caller must hold for what it is asking to do. */
final case class Scope(value: String)

object Scope {
  val read: Scope = Scope("jobs:read")
  val write: Scope = Scope("jobs:write")
  val admin: Scope = Scope("jobs:admin")
}

/** A refusal, recorded so an operator can see which right was missing. */
final case class Denial(at: Instant, path: String, missing: Option[Scope], reason: String)

/** Where refusals are recorded. */
trait Audit[F[_]] {
  def denied(denial: Denial): F[Unit]
  def denials: F[List[Denial]]
}

object Audit {

  val bound: Int = 1024

  def held[F[_]](ref: Ref[F, List[Denial]])(implicit F: Sync[F]): Audit[F] =
    new Audit[F] {
      def denied(denial: Denial): F[Unit] = ref.update(kept => (kept :+ denial).takeRight(bound))
      def denials: F[List[Denial]] = ref.get
    }

  def create[F[_]: Sync]: F[Audit[F]] = Ref.of[F, List[Denial]](Nil).map(held[F])
}

/** Why a caller was refused. The refusal itself carries no state. */
sealed trait Refusal

object Refusal {
  case object NoToken extends Refusal
  final case class BadToken(reason: String) extends Refusal
  final case class MissingScope(scope: Scope) extends Refusal
}

/** Checks a bearer token against the keys its issuer publishes (R-13). */
final class Guard[F[_]] private (keys: Jwks, audit: Audit[F])(implicit F: Sync[F]) {

  /** Says whether the caller holds the right this path needs. */
  def allows(path: String, authorization: Option[String], scope: Scope): F[Either[Refusal, Unit]] =
    authorization.map(_.trim).filter(_.toLowerCase.startsWith("bearer ")) match {
      case None => record(path, Refusal.NoToken, None).as(Left(Refusal.NoToken))
      case Some(header) =>
        val compact = header.drop("bearer ".length).trim
        F.realTimeInstant.flatMap { now =>
          Jwt.claims(compact, keys, now) match {
            case Left(failure) =>
              val refusal = Refusal.BadToken(failure.toString)
              record(path, refusal, None).as(Left(refusal))
            case Right(claims) =>
              if (claims.scopes.value.map(_.value).contains(scope.value)) F.pure(Right(()))
              else {
                val refusal = Refusal.MissingScope(scope)
                record(path, refusal, Some(scope)).as(Left(refusal))
              }
          }
        }
    }

  private def record(path: String, refusal: Refusal, missing: Option[Scope]): F[Unit] =
    F.realTimeInstant.flatMap { now =>
      val reason = refusal match {
        case Refusal.NoToken => "no bearer token"
        case Refusal.BadToken(why) => s"the token does not verify: $why"
        case Refusal.MissingScope(scope) => s"the token does not carry ${scope.value}"
      }
      audit.denied(Denial(now, path, missing, reason))
    }
}

object Guard {

  def apply[F[_]: Sync](keys: Jwks, audit: Audit[F]): Guard[F] = new Guard(keys, audit)
}
