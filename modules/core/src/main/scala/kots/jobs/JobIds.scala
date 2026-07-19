package kots.jobs

import cats.Functor
import cats.effect.kernel.{Ref, Sync}
import cats.syntax.all._

/** Source of job identities; a port, so a test can make them predictable. */
trait JobIds[F[_]] {
  def next: F[JobId]
}

object JobIds {

  /** Identities from the platform's generator. */
  def random[F[_]](implicit F: Sync[F]): JobIds[F] =
    new JobIds[F] {
      val next: F[JobId] = F.delay(JobId(java.util.UUID.randomUUID().toString))
    }

  /** Identities counted from one, under a stated prefix. */
  def counting[F[_]: Functor: Ref.Make](prefix: String): F[JobIds[F]] =
    Ref.of[F, Long](0L).map { ref =>
      new JobIds[F] {
        val next: F[JobId] = ref.modify(n => (n + 1, JobId(s"$prefix-${n + 1}")))
      }
    }
}
