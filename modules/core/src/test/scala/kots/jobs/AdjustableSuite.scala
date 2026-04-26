package kots.jobs

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all._
import munit.CatsEffectSuite

import scala.concurrent.duration._

class AdjustableSuite extends CatsEffectSuite {

  private val echo = TaskName("echo")

  private val double = TaskName("double")

  test("a rate a worker is given paces that task and no other") {
    TestControl
      .executeEmbed(for {
        adjustable <- Adjustable.create[IO](2)
        _ <- adjustable.rateLimit(echo, Some(25.0d))
        started <- IO.monotonic
        _ <- List.range(0, 4).traverse_(_ => adjustable.paced(echo))
        paced <- IO.monotonic
        _ <- List.range(0, 4).traverse_(_ => adjustable.paced(double))
        free <- IO.monotonic
      } yield (paced - started, free - paced))
      .map { case (rated, unrated) =>
        assertEquals(rated, 120.millis)
        assertEquals(unrated, Duration.Zero)
      }
  }

  test("a rate changed between two jobs spaces the next by the new rate") {
    TestControl
      .executeEmbed(for {
        adjustable <- Adjustable.create[IO](2)
        _ <- adjustable.rateLimit(echo, Some(1.0d))
        _ <- adjustable.paced(echo)
        started <- IO.monotonic
        _ <- adjustable.rateLimit(echo, Some(10.0d))
        _ <- adjustable.paced(echo)
        paced <- IO.monotonic
      } yield paced - started)
      .assertEquals(100.millis)
  }
}
