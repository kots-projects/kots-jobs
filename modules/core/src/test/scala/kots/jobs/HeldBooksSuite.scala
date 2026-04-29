package kots.jobs

import cats.effect.IO
import cats.syntax.all._
import kots.cache.mem.MemCache
import kots.messaging.{Consumer, ConsumerSettings, Entropy, Envelope, MessageId}
import kots.messaging.mem.MemBroker
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** A job a worker hands back is no longer in its books, and counted once. */
final class HeldBooksSuite extends CatsEffectSuite {

  private val slow: Task[IO, String, String] =
    Task.of(TaskName("slow"), Codecs.text, Codecs.text)(value => IO.never.as(value))

  private val queue = Dest.of("held-books")

  private def balanced(stats: WorkerStats): Boolean =
    stats.counts.received == stats.reserved + stats.active + stats.counts.total

  private def envelope(job: JobEnvelope): Envelope[Array[Byte]] =
    Envelope(MessageId(s"m-${job.id.value}"), job.message, 1, redelivered = false)

  private def worker: IO[(Worker[IO], WorkerState[IO])] =
    for {
      broker <- MemBroker.create[IO, Array[Byte]](Entropy.const[IO](0.5d))
      producer <- broker.producer(queue).allocated.map(_._1)
      consumer <- broker.consumer(queue, ConsumerSettings.default).allocated.map(_._1): IO[Consumer[IO, Array[Byte]]]
      results <- MemCache.of[IO, JobId, JobRecord]
      revoked <- (MemCache.of[IO, JobId, Revocation], MemCache.of[IO, Stamp, Revocation]).mapN(Revocations(_, _))
      adjustable <- Adjustable.create[IO](1)
      made <- Worker.managed(consumer, producer, Registry.empty[IO].register(slow), results, revoked, adjustable, None)
      state <- IO.fromOption(made.state)(new AssertionError("a managed worker has no state"))
    } yield (made, state)

  test("a job that may not start yet is not held once it is offered again") {
    for {
      pair <- worker
      (made, state) = pair
      now <- IO.realTime
      job = JobEnvelope(JobId("j-1"), slow.name, Codecs.text.encode("x"), JobOptions.default.notBefore(now + 1.hour))
      _ <- made.handle(envelope(job))
      held <- state.reserved
      stats <- state.stats(1)
    } yield {
      assertEquals(held, Nil)
      assert(balanced(stats), stats.toString)
    }
  }

  test("a job cancelled while it runs is not held, and not counted as finished") {
    for {
      pair <- worker
      (made, state) = pair
      job = JobEnvelope(JobId("j-2"), slow.name, Codecs.text.encode("x"))
      running <- made.handle(envelope(job)).start
      _ <- state.active.iterateUntil(_.nonEmpty)
      _ <- running.cancel
      held <- (state.reserved, state.active).tupled
      stats <- state.stats(1)
    } yield {
      assertEquals(held, (Nil, Nil))
      assertEquals(stats.counts, WorkerCounts.zero)
    }
  }
}
