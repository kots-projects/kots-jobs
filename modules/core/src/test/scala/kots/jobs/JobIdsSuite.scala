package kots.jobs

import cats.effect.IO
import cats.syntax.all._
import munit.CatsEffectSuite

class JobIdsSuite extends CatsEffectSuite {

  test("counted identities follow their prefix in order") {
    JobIds.counting[IO]("run").flatMap(ids => (ids.next, ids.next).tupled).map {
      case (first, second) =>
        assertEquals(first, JobId("run-1"))
        assertEquals(second, JobId("run-2"))
    }
  }

  test("generated identities differ") {
    val ids = JobIds.random[IO]
    (ids.next, ids.next).tupled.map { case (first, second) => assertNotEquals(first, second) }
  }
}
