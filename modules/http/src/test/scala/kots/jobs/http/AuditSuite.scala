package kots.jobs.http

import cats.effect.IO
import cats.syntax.all._
import munit.CatsEffectSuite

import java.time.Instant

/** What the audit keeps when refusals keep coming. */
class AuditSuite extends CatsEffectSuite {

  private def denial(n: Int): Denial = Denial(Instant.EPOCH, s"/p$n", None, "no bearer token")

  test("the audit keeps the newest denials up to its bound") {
    val total = Audit.bound * 2
    for {
      audit <- Audit.create[IO]
      _ <- (1 to total).toList.traverse_(n => audit.denied(denial(n)))
      kept <- audit.denials
    } yield {
      assertEquals(kept.size, Audit.bound)
      assertEquals(kept.last, denial(total))
      assertEquals(kept.head, denial(total - Audit.bound + 1))
    }
  }
}
