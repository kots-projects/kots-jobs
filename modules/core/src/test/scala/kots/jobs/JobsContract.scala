package kots.jobs

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** What one contract case is given: a client, a worker's parts and a store. */
private[jobs] final case class Rig(
  client: Client[IO],
  consumer: Consumer[IO, Array[Byte]],
  producer: Producer[IO, Array[Byte]],
  results: Cache[IO, JobId, JobRecord],
  admin: Admin[IO],
  registry: Registry[IO],
) {
  def step: IO[Option[Envelope[Array[Byte]]]] = Worker.step(consumer, registry, results)

  def drain: IO[Int] = Worker.drain(consumer, registry, results)

  def stateOf(id: JobId): IO[JobState] = Results.state(results, id)

  def recordOf(id: JobId): IO[Option[JobRecord]] = Results.read(results, id)
}

/** The suite every broker and store pair this project runs on must pass. */
abstract class JobsContract extends CatsEffectSuite {

  /** A broker and a result store, built together and torn down together. */
  def pair: Resource[IO, (Broker[IO, Array[Byte]], Cache[IO, JobId, JobRecord])]

  private val destination = Destination("jobs")
  private val settings = ConsumerSettings.default.withBackoff(Backoff.none)

  private val echo: Task[IO, String, String] =
    Task.of(TaskName("echo"), Codecs.text, Codecs.text)(IO.pure)

  private val double: Task[IO, Int, Int] =
    Task.of(TaskName("double"), Codecs.number, Codecs.number)(n => IO.pure(n * 2))

  private val secretive: Task[IO, String, String] =
    Task.of(TaskName("secretive"), Codecs.text, Codecs.text)(_ =>
      IO.raiseError[String](new IllegalStateException("refused"))
    )

  private val registry: Registry[IO] =
    Registry.empty[IO].register(echo).register(double).register(secretive)

  private def rig: Resource[IO, Rig] =
    pair.flatMap { case (broker, results) =>
      (broker.producer(destination), broker.consumer(destination, settings)).tupled.evalMap {
        case (producer, consumer) =>
          JobIds.counting[IO]("job").map(ids =>
            Rig(Client(producer, ids, results), consumer, producer, results, broker.admin, registry)
          )
      }
    }

  private def withRig(body: Rig => IO[Unit]): IO[Unit] = rig.use(body)

  test("a submitted job runs and its typed result is readable") {
    withRig { rig =>
      for {
        result <- rig.client.submit(echo, "one")
        _ <- rig.step
        out <- result.poll
      } yield assertEquals(out, Some("one"))
    }
  }

  test("a job is pending before it runs and successful after") {
    withRig { rig =>
      for {
        result <- rig.client.submit(echo, "one")
        before <- result.state
        pending <- result.poll
        _ <- rig.step
        after <- result.state
        ready <- result.ready
      } yield {
        assertEquals(before, JobState.Pending)
        assertEquals(pending, None)
        assertEquals(after, JobState.Success)
        assertEquals(ready, true)
      }
    }
  }

  test("each submitted job gets its own identity and its own result") {
    withRig { rig =>
      for {
        first <- rig.client.submit(double, 21)
        second <- rig.client.submit(double, 50)
        _ <- rig.drain
        one <- first.poll
        two <- second.poll
      } yield {
        assertNotEquals(first.id, second.id)
        assertEquals(one, Some(42))
        assertEquals(two, Some(100))
      }
    }
  }

  test("a job that fails records the failure and its error type") {
    withRig { rig =>
      for {
        result <- rig.client.submit(secretive, "the argument")
        _ <- rig.step
        held <- rig.recordOf(result.id)
      } yield {
        assertEquals(held.map(_.state), Some(JobState.Failure))
        assertEquals(held.flatMap(_.error).map(_.kind), Some("java.lang.IllegalStateException"))
      }
    }
  }

  test("a failure record quotes nothing the job was given") {
    withRig { rig =>
      for {
        result <- rig.client.submit(secretive, "the argument")
        _ <- rig.step
        held <- rig.recordOf(result.id)
      } yield {
        val written = held.flatMap(_.error).fold("")(e => s"${e.kind} ${e.description}")
        assert(!written.contains("the argument"), "the failure record quoted the argument")
      }
    }
  }

  test("awaiting a job that failed raises rather than returning nothing") {
    withRig { rig =>
      for {
        result <- rig.client.submit(secretive, "one")
        _ <- rig.step
        raised <- result.poll.attempt
      } yield assertEquals(
        raised.left.toOption.map(_.getClass),
        Some(classOf[JobDidNotSucceed]),
      )
    }
  }

  test("a job naming no registered task is parked and not tried again") {
    withRig { rig =>
      val stranger = JobEnvelope(JobId("stranger"), TaskName("absent"), Codecs.text.encode("x"))
      for {
        _ <- rig.producer.send(stranger.message)
        _ <- rig.step
        again <- rig.step
        held <- rig.recordOf(JobId("stranger"))
      } yield {
        assertEquals(again, None)
        assertEquals(held.map(_.state), Some(JobState.Rejected))
      }
    }
  }

  test("a message with no job identity is parked and not tried again") {
    withRig { rig =>
      for {
        _ <- rig.producer.send(Message.of(Codecs.text.encode("x")))
        _ <- rig.step
        again <- rig.step
      } yield assertEquals(again, None)
    }
  }

  test("arguments that will never parse are parked, not retried") {
    withRig { rig =>
      val poison = JobEnvelope(JobId("poison"), double.name, Codecs.text.encode("not a number"))
      for {
        _ <- rig.producer.send(poison.message)
        _ <- rig.step
        again <- rig.step
        held <- rig.recordOf(JobId("poison"))
      } yield {
        assertEquals(again, None)
        assertEquals(held.map(_.state), Some(JobState.Rejected))
        assertEquals(held.flatMap(_.error).map(_.kind), Some(classOf[JobFailure.Undecodable].getName))
      }
    }
  }

  test("a task that fails leaves no result and the job comes back") {
    withRig { rig =>
      Ref.of[IO, Int](0).flatMap { attempts =>
        val flaky: Task[IO, String, String] =
          Task.of(TaskName("flaky"), Codecs.text, Codecs.text)(value =>
            attempts.updateAndGet(_ + 1).flatMap {
              case 1 => IO.raiseError(new RuntimeException("first attempt fails"))
              case _ => IO.pure(value)
            }
          )
        val withFlaky = registry.register(flaky)
        val job = JobEnvelope(JobId("flaky-1"), flaky.name, Codecs.text.encode("two"))
        val handle = new JobResult(JobId("flaky-1"), Codecs.text, rig.results)
        for {
          _ <- rig.producer.send(job.message)
          _ <- Worker.step(rig.consumer, withFlaky, rig.results)
          failed <- rig.stateOf(JobId("flaky-1"))
          _ <- Worker.step(rig.consumer, withFlaky, rig.results)
          out <- handle.poll
          spent <- attempts.get
        } yield {
          assertEquals(failed, JobState.Failure)
          assertEquals(out, Some("two"))
          assertEquals(spent, 2)
        }
      }
    }
  }

  test("a lower ranked state does not replace a higher ranked one") {
    withRig { rig =>
      val id = JobId("ranked")
      for {
        _ <- Results.record(rig.results, JobRecord.succeeded(id, echo.name, 1, Codecs.text.encode("done")))
        _ <- Results.record(rig.results, JobRecord.at(id, echo.name, JobState.Started, 2))
        state <- rig.stateOf(id)
        out <- new JobResult(id, Codecs.text, rig.results).poll
      } yield {
        assertEquals(state, JobState.Success)
        assertEquals(out, Some("done"))
      }
    }
  }

  test("a higher ranked state replaces a lower ranked one") {
    withRig { rig =>
      val id = JobId("ranked-up")
      for {
        _ <- Results.record(rig.results, JobRecord.at(id, echo.name, JobState.Received, 1))
        _ <- Results.record(rig.results, JobRecord.at(id, echo.name, JobState.Started, 1))
        state <- rig.stateOf(id)
      } yield assertEquals(state, JobState.Started)
    }
  }

  test("a job told to ignore its result records nothing at all") {
    withRig { rig =>
      for {
        result <- rig.client.submit(echo, "one", JobOptions.default.ignoringResult)
        before <- rig.recordOf(result.id)
        _ <- rig.step
        after <- rig.recordOf(result.id)
        state <- result.state
      } yield {
        assertEquals(before, None)
        assertEquals(after, None)
        assertEquals(state, JobState.Pending)
      }
    }
  }

  test("a forgotten result is gone and its job reads as pending again") {
    withRig { rig =>
      for {
        result <- rig.client.submit(echo, "one")
        _ <- rig.step
        _ <- result.forget
        held <- rig.recordOf(result.id)
        state <- result.state
      } yield {
        assertEquals(held, None)
        assertEquals(state, JobState.Pending)
      }
    }
  }

  test("awaiting a job that never runs gives up when its patience is spent") {
    withRig { rig =>
      rig.client
        .submit(echo, "one")
        .flatMap(_.await(50.millis, 10.millis).attempt)
        .map(raised => assertEquals(raised.left.toOption.map(_.getClass), Some(classOf[JobNotReady])))
    }
  }

  test("awaiting a job that runs returns what it produced") {
    withRig { rig =>
      for {
        result <- rig.client.submit(echo, "one")
        waiting <- result.await(2.seconds, 5.millis).start
        _ <- rig.step
        out <- waiting.joinWithNever
      } yield assertEquals(out, "one")
    }
  }

  test("a job asked to track its start is seen running before it finishes") {
    withRig { rig =>
      Ref.of[IO, Option[JobState]](None).flatMap { seen =>
        val watched: Task[IO, String, String] =
          Task.of(TaskName("watched"), Codecs.text, Codecs.text)(value =>
            Results.state(rig.results, JobId("job-1")).flatMap(s => seen.set(Some(s))).as(value)
          )
        for {
          result <- rig.client.submit(watched, "one", JobOptions.default.trackingStarted)
          _ <- Worker.step(rig.consumer, registry.register(watched), rig.results)
          during <- seen.get
          after <- result.state
        } yield {
          assertEquals(during, Some(JobState.Started))
          assertEquals(after, JobState.Success)
        }
      }
    }
  }

  test("a job not asked to track its start is not seen running") {
    withRig { rig =>
      Ref.of[IO, Option[JobState]](None).flatMap { seen =>
        val quiet: Task[IO, String, String] =
          Task.of(TaskName("quiet"), Codecs.text, Codecs.text)(value =>
            Results.state(rig.results, JobId("job-1")).flatMap(s => seen.set(Some(s))).as(value)
          )
        for {
          _ <- rig.client.submit(quiet, "one")
          _ <- Worker.step(rig.consumer, registry.register(quiet), rig.results)
          during <- seen.get
        } yield assertEquals(during, Some(JobState.Pending))
      }
    }
  }

  test("a drained destination hands out nothing and reports no depth") {
    withRig { rig =>
      for {
        _ <- rig.client.submit(echo, "one")
        taken <- rig.drain
        depth <- rig.admin.depth(destination)
      } yield {
        assertEquals(taken, 1)
        assertEquals(depth.getOrElse(0L), 0L)
      }
    }
  }
}
