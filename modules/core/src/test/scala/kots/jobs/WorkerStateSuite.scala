package kots.jobs

import cats.effect.IO
import cats.effect.kernel.Ref
import cats.syntax.all._
import munit.CatsEffectSuite

class WorkerStateSuite extends CatsEffectSuite {

  private def job(n: Int): JobEnvelope =
    JobEnvelope(JobId(s"j-$n"), TaskName("echo"), Codecs.text.encode("x"))

  private def balanced(stats: WorkerStats): Boolean =
    stats.counts.received == stats.reserved + stats.active + stats.counts.total

  test("every stats snapshot accounts for each received job exactly once") {
    for {
      state <- WorkerState.create[IO]
      done <- Ref.of[IO, Boolean](false)
      broken <- Ref.of[IO, List[WorkerStats]](Nil)
      work = (1 to 5000).toList.traverse_ { n =>
        state.reserve(job(n)) *> state.start(job(n)) *> state.finish(job(n), JobState.Success)
      } *> done.set(true)
      watch = state
        .stats(1)
        .flatMap(s => if (balanced(s)) IO.unit else broken.update(s :: _))
        .productR(done.get)
        .iterateUntil(identity)
      _ <- (work, watch).parTupled
      seen <- broken.get
    } yield assertEquals(seen.take(3), Nil)
  }

  test("a terminated job stays active until it finishes") {
    for {
      state <- WorkerState.create[IO]
      _ <- state.reserve(job(1))
      signal <- state.start(job(1))
      first <- state.terminate(job(1).id)
      still <- state.active
      _ <- signal.get
      _ <- state.finish(job(1), JobState.Revoked)
      after <- state.active
    } yield {
      assert(first)
      assertEquals(still.map(_.id), List(job(1).id))
      assertEquals(after, Nil)
    }
  }
}
