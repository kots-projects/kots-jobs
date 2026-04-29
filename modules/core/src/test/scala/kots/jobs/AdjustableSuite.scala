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

  test("a raised rate moves a job already waiting to the new spacing") {
    TestControl
      .executeEmbed(for {
        adjustable <- Adjustable.create[IO](2)
        _ <- adjustable.rateLimit(echo, Some(0.1d))
        _ <- adjustable.paced(echo)
        waiting <- (IO.sleep(1.second) *> adjustable.paced(echo) *> IO.monotonic).start
        _ <- IO.sleep(2.seconds)
        _ <- adjustable.rateLimit(echo, Some(10.0d))
        begun <- waiting.joinWithNever
      } yield begun)
      .assertEquals(2.seconds)
  }

  test("a lowered rate holds a job already waiting to the new spacing") {
    TestControl
      .executeEmbed(for {
        adjustable <- Adjustable.create[IO](2)
        _ <- adjustable.rateLimit(echo, Some(10.0d))
        _ <- adjustable.paced(echo)
        waiting <- (adjustable.paced(echo) *> IO.monotonic).start
        _ <- IO.sleep(50.millis)
        _ <- adjustable.rateLimit(echo, Some(0.1d))
        begun <- waiting.joinWithNever
      } yield begun)
      .assertEquals(10.seconds)
  }

  test("a rate change on another task leaves a waiting job in its slot") {
    TestControl
      .executeEmbed(for {
        adjustable <- Adjustable.create[IO](2)
        _ <- adjustable.rateLimit(echo, Some(0.1d))
        _ <- adjustable.paced(echo)
        waiting <- (adjustable.paced(echo) *> IO.monotonic).start
        _ <- IO.sleep(2.seconds)
        _ <- adjustable.rateLimit(double, Some(10.0d))
        begun <- waiting.joinWithNever
      } yield begun)
      .assertEquals(10.seconds)
  }

  test("a shrink cut off while jobs hold the pool keeps the size it had") {
    TestControl
      .executeEmbed(for {
        adjustable <- Adjustable.create[IO](2)
        _ <- List.fill(2)(adjustable.within(IO.never[Unit])).traverse(_.start)
        _ <- IO.sleep(1.second)
        _ <- adjustable.resize(1).timeoutTo(1.second, IO.unit)
        size <- adjustable.poolSize
      } yield size)
      .assertEquals(2)
  }

  test("a rate change landing as a wait ends re-paces that job, never doubling a start") {
    val told = Told(Limits.none, events = true, stopped = false, 3, Map.empty, Map.empty, Map.empty)
      .rated(echo, Some(0.1d))
    val (first, _) = told.pace(echo, Duration.Zero)
    val (second, slot) = first.pace(echo, 1.second)
    val (third, _) = second.pace(echo, 1.second)
    val changed = third.rated(echo, Some(10.0d))
    val (arrival, arrived) = changed.arrive(echo, 10.seconds, slot.map(_._2).getOrElse(-1L))
    val (again, waits) = arrival.pace(echo, 10.seconds)
    val (_, next) = again.pace(echo, 10.seconds)
    assertEquals(arrived, false)
    assertEquals(waits, None)
    assertEquals(next.map(_._1), Some(10100.millis))
  }

  test("a job whose wait ends keeps the spacing for the next after a change") {
    TestControl
      .executeEmbed(for {
        adjustable <- Adjustable.create[IO](2)
        _ <- adjustable.rateLimit(echo, Some(1.0d))
        _ <- adjustable.paced(echo)
        _ <- adjustable.paced(echo)
        _ <- adjustable.rateLimit(echo, Some(2.0d))
        _ <- adjustable.paced(echo)
        begun <- IO.monotonic
      } yield begun)
      .assertEquals(1500.millis)
  }
}
