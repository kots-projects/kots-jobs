package kots.jobs

import cats.effect.IO
import cats.syntax.all._
import munit.CatsEffectSuite

import java.time.Instant

/** What the feed alone says about the cluster. */
class MonitorSuite extends CatsEffectSuite {

  private val at = Instant.parse("2026-01-01T00:00:00Z")
  private val id = JobId("j")
  private val task = TaskName("t")

  test("every job event moves the job to the state it names") {
    Monitor.create[IO].flatMap { monitor =>
      for {
        _ <- monitor.apply(JobEvent.Sent(id, task, at))
        pending <- monitor.snapshot.map(_.stateOf(id))
        _ <- monitor.apply(JobEvent.Received(id, task, "w", at))
        received <- monitor.snapshot.map(_.stateOf(id))
        _ <- monitor.apply(JobEvent.Started(id, task, "w", at))
        started <- monitor.snapshot.map(_.stateOf(id))
        _ <- monitor.apply(JobEvent.Retried(id, task, "w", at, 2))
        retried <- monitor.snapshot.map(_.stateOf(id))
        _ <- monitor.apply(JobEvent.Failed(id, task, "w", at, "E"))
        failed <- monitor.snapshot.map(_.stateOf(id))
        counts <- monitor.snapshot.map(_.counts)
      } yield {
        assertEquals(pending, JobState.Pending)
        assertEquals(received, JobState.Received)
        assertEquals(started, JobState.Started)
        assertEquals(retried, JobState.Started, "a retry moved a started job backwards")
        assertEquals(failed, JobState.Failure)
        assertEquals(counts.received, 1L)
        assertEquals(counts.failed, 1L)
      }
    }
  }

  test("a rejected job and a revoked one are counted the way they happened") {
    Monitor.create[IO].flatMap { monitor =>
      for {
        _ <- monitor.apply(JobEvent.Rejected(JobId("a"), task, "w", at, "E"))
        _ <- monitor.apply(JobEvent.Revoked(JobId("b"), task, "w", at))
        snapshot <- monitor.snapshot
      } yield {
        assertEquals(snapshot.stateOf(JobId("a")), JobState.Rejected)
        assertEquals(snapshot.stateOf(JobId("b")), JobState.Revoked)
        assertEquals(snapshot.counts.revoked, 1L)
        assertEquals(snapshot.tasks.get(JobId("a")), Some(task))
      }
    }
  }

  test("a job nothing has been said about is pending") {
    Monitor.create[IO].flatMap(_.snapshot.map(s => assertEquals(s.stateOf(JobId("never")), JobState.Pending)))
  }

  test("an event that cannot be read is parked and does not stop the reading") {
    Noop.broker[IO].flatMap { broker =>
      broker
        .producer(Noop.destination)
        .use(producer =>
          producer.send(kots.messaging.Message.of("not an event".getBytes("UTF-8"))) *>
            producer.send(
              kots.messaging.Message.of(EventCodec.event.encode(JobEvent.WorkerOnline("w", at)))
            )
        ) *>
        broker
          .consumer(Noop.destination, Noop.settings)
          .use(consumer =>
            Monitor.create[IO].flatMap(monitor =>
              monitor.drain(consumer).flatMap(read => monitor.snapshot.map(read -> _))
            )
          )
          .map { case (read, snapshot) =>
            assertEquals(read, 1, "the unreadable event was counted as read")
            assertEquals(snapshot.workersPresent, List("w"))
          }
    }
  }
}
