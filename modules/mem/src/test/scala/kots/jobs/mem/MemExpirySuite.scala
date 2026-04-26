package kots.jobs.mem

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all._
import kots.cache.Expiry
import kots.jobs._
import kots.messaging.{Backoff, ConsumerSettings, Destination, Entropy}
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** A stored result is held for as long as the store was told to hold it. */
class MemExpirySuite extends CatsEffectSuite {

  private val destination = Dest.of("jobs")
  private val settings = ConsumerSettings.default.withBackoff(Backoff.none)

  private val echo: Task[IO, String, String] =
    Task.of(TaskName("echo"), Codecs.text, Codecs.text)(IO.pure)

  private def ran(expiry: Expiry, waiting: FiniteDuration): IO[(Option[String], JobState)] =
    MemJobs.create[IO](Entropy.const[IO](0.5d), expiry).flatMap { case (broker, store) =>
      (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
        case (producer, consumer) =>
          for {
            ids <- JobIds.counting[IO]("job")
            result <- Client(producer, Dest.of("jobs"), ids, store).submit(echo, "one")
            _ <- Worker(consumer, Registry.empty[IO].register(echo), store).step
            _ <- IO.sleep(waiting)
            out <- result.poll
            state <- result.state
          } yield (out, state)
      }
    }

  test("a result is readable while its time to live has not run out") {
    TestControl
      .executeEmbed(ran(Expiry.ttl(10.minutes), 9.minutes))
      .map { case (out, state) =>
        assertEquals(out, Some("one"))
        assertEquals(state, JobState.Success)
      }
  }

  test("a result past its time to live is gone and its job reads as pending") {
    TestControl
      .executeEmbed(ran(Expiry.ttl(10.minutes), 11.minutes))
      .map { case (out, state) =>
        assertEquals(out, None)
        assertEquals(state, JobState.Pending)
      }
  }

  test("a store told to hold nothing forever keeps the result") {
    TestControl
      .executeEmbed(ran(Expiry.none, 365.days))
      .map { case (out, _) => assertEquals(out, Some("one")) }
  }
}
