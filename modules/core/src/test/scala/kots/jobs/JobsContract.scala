package kots.jobs

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.syntax.all._
import kots.cache.Cache
import kots.cache.mem.MemCache
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** What one contract case is given: a client, a worker's parts and a store. */
private[jobs] final case class Rig(
  broker: Broker[IO, Array[Byte]],
  client: Client[IO],
  consumer: Consumer[IO, Array[Byte]],
  producer: Producer[IO, Array[Byte]],
  results: Cache[IO, JobId, JobRecord],
  admin: Admin[IO],
  registry: Registry[IO],
) {
  val worker: Worker[IO] = Worker(consumer, registry, results)

  def step: IO[Option[Envelope[Array[Byte]]]] = worker.step

  def drain: IO[Int] = worker.drain

  def workerFor(extra: Registry[IO]): Worker[IO] = Worker(consumer, extra, results)

  def retryingWorker(extra: Registry[IO]): Worker[IO] =
    Worker.retrying(consumer, producer, extra, results)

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
            Rig(broker, Client(producer, ids, results), consumer, producer, results, broker.admin, registry)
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
          _ <- rig.workerFor(withFlaky).step
          failed <- rig.stateOf(JobId("flaky-1"))
          _ <- rig.workerFor(withFlaky).step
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
          _ <- rig.workerFor(registry.register(watched)).step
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
          _ <- rig.workerFor(registry.register(quiet)).step
          during <- seen.get
        } yield assertEquals(during, Some(JobState.Pending))
      }
    }
  }

  test("a worker never runs more jobs at once than it was allowed") {
    withRig { rig =>
      (Ref.of[IO, Int](0), Ref.of[IO, Int](0)).tupled.flatMap { case (running, peak) =>
        val crowded: Task[IO, String, String] =
          Task.of(TaskName("crowded"), Codecs.text, Codecs.text)(value =>
            running.updateAndGet(_ + 1).flatMap(n => peak.update(_ max n)) *>
              IO.sleep(5.millis) *>
              running.update(_ - 1).as(value)
          )
        val settings = WorkerSettings.default.withConcurrency(2)
        val all = registry.register(crowded)
        for {
          _ <- List.range(0, 12).traverse_(n => rig.client.submit(crowded, n.toString))
          _ <- Worker(rig.consumer, all, rig.results, settings).serve.use(_ => IO.sleep(300.millis))
          highest <- peak.get
          left <- rig.admin.depth(destination)
        } yield {
          assert(highest <= 2, s" jobs ran at once against a bound of two")
          assert(highest > 1, "the bound was never actually reached")
          assertEquals(left.getOrElse(0L), 0L)
        }
      }
    }
  }

  test("a worker let go finishes the job it is holding") {
    withRig { rig =>
      Ref.of[IO, Boolean](false).flatMap { finished =>
        val slow: Task[IO, String, String] =
          Task.of(TaskName("slow"), Codecs.text, Codecs.text)(value =>
            IO.sleep(100.millis) *> finished.set(true).as(value)
          )
        for {
          result <- rig.client.submit(slow, "one")
          _ <- Worker(rig.consumer, registry.register(slow), rig.results, WorkerSettings.default)
            .serve
            .use(_ => IO.sleep(30.millis))
          done <- finished.get
          state <- result.state
        } yield {
          assertEquals(done, true)
          assertEquals(state, JobState.Success)
        }
      }
    }
  }

  test("a job acknowledged late comes back when it fails") {
    withRig { rig =>
      for {
        result <- rig.client.submit(secretive, "one", JobOptions.default.acknowledgingLate)
        _ <- rig.step
        depth <- rig.admin.depth(destination)
        state <- result.state
      } yield {
        assertEquals(depth.getOrElse(0L), 1L)
        assertEquals(state, JobState.Failure)
      }
    }
  }

  test("a job acknowledged early is gone even though it failed") {
    withRig { rig =>
      for {
        result <- rig.client.submit(secretive, "one", JobOptions.default.acknowledgingEarly)
        _ <- rig.step
        depth <- rig.admin.depth(destination)
        again <- rig.step
        state <- result.state
      } yield {
        assertEquals(depth.getOrElse(0L), 0L)
        assertEquals(again, None)
        assertEquals(state, JobState.Failure)
      }
    }
  }

  test("a job past its soft limit is stopped and allowed to clean up") {
    withRig { rig =>
      Ref.of[IO, Boolean](false).flatMap { cleaned =>
        val endless: Task[IO, String, String] =
          Task.of(TaskName("endless"), Codecs.text, Codecs.text)(value =>
            (IO.sleep(1.hour).as(value)).onCancel(cleaned.set(true))
          )
        for {
          result <- rig.client.submit(
            endless,
            "one",
            JobOptions.default.withSoftTimeLimit(50.millis),
          )
          _ <- rig.workerFor(registry.register(endless)).step
          held <- rig.recordOf(result.id)
          tidied <- cleaned.get
        } yield {
          assertEquals(held.map(_.state), Some(JobState.Failure))
          assertEquals(held.flatMap(_.error).map(_.kind), Some(classOf[SoftTimeLimitExceeded].getName))
          assertEquals(tidied, true)
        }
      }
    }
  }

  test("a job past its hard limit is stopped outright") {
    withRig { rig =>
      val endless: Task[IO, String, String] =
        Task.of(TaskName("endless"), Codecs.text, Codecs.text)(value => IO.sleep(1.hour).as(value))
      for {
        result <- rig.client.submit(
          endless,
          "one",
          JobOptions.default.withHardTimeLimit(50.millis),
        )
        _ <- rig.workerFor(registry.register(endless)).step
        held <- rig.recordOf(result.id)
      } yield {
        assertEquals(held.map(_.state), Some(JobState.Failure))
        assertEquals(held.flatMap(_.error).map(_.kind), Some(classOf[TimeLimitExceeded].getName))
      }
    }
  }

  test("a job with both limits is stopped by the softer of the two") {
    withRig { rig =>
      val endless: Task[IO, String, String] =
        Task.of(TaskName("endless"), Codecs.text, Codecs.text)(value => IO.sleep(1.hour).as(value))
      for {
        result <- rig.client.submit(
          endless,
          "one",
          JobOptions.default.withSoftTimeLimit(30.millis).withHardTimeLimit(2.seconds),
        )
        _ <- rig.workerFor(registry.register(endless)).step
        held <- rig.recordOf(result.id)
      } yield assertEquals(
        held.flatMap(_.error).map(_.kind),
        Some(classOf[SoftTimeLimitExceeded].getName),
      )
    }
  }

  test("a job that finishes within its limits is untouched by them") {
    withRig { rig =>
      for {
        result <- rig.client.submit(
          echo,
          "one",
          JobOptions.default.withSoftTimeLimit(1.minute).withHardTimeLimit(2.minutes),
        )
        _ <- rig.step
        out <- result.poll
      } yield assertEquals(out, Some("one"))
    }
  }

  test("a job held past its lease keeps its message while the worker renews") {
    withRig { rig =>
      val lease = 100.millis
      val slow: Task[IO, String, String] =
        Task.of(TaskName("slow"), Codecs.text, Codecs.text)(value => IO.sleep(400.millis).as(value))
      val held = ConsumerSettings.default.withBackoff(Backoff.none).withLease(lease)
      rig.broker.consumer(destination, held).use { consumer =>
        for {
          result <- rig.client.submit(slow, "one")
          _ <- Worker(consumer, registry.register(slow), rig.results, WorkerSettings.default.holdingFor(lease)).step
          out <- result.poll
          depth <- rig.admin.depth(destination)
        } yield {
          assertEquals(out, Some("one"))
          assertEquals(depth.getOrElse(0L), 0L)
        }
      }
    }
  }

  test("a job held past its lease without renewal is offered again") {
    withRig { rig =>
      val lease = 100.millis
      val slow: Task[IO, String, String] =
        Task.of(TaskName("slow"), Codecs.text, Codecs.text)(value => IO.sleep(400.millis).as(value))
      val held = ConsumerSettings.default.withBackoff(Backoff.none).withLease(lease)
      (rig.broker.consumer(destination, held), rig.broker.consumer(destination, held)).tupled.use {
        case (first, second) =>
          for {
            _ <- rig.client.submit(slow, "one")
            running <- Worker(first, registry.register(slow), rig.results).step.start
            _ <- IO.sleep(250.millis)
            offered <- second.receive
            _ <- running.cancel
          } yield assert(offered.isDefined, "an unrenewed lease did not lapse")
      }
    }
  }

  test("a job that fails is offered again until its budget is spent") {
    withRig { rig =>
      Ref.of[IO, Int](0).flatMap { attempts =>
        val doomed: Task[IO, String, String] =
          Task.of(TaskName("doomed"), Codecs.text, Codecs.text)(_ =>
            attempts.update(_ + 1) *> IO.raiseError[String](new RuntimeException("always"))
          )
        val all = registry.register(doomed)
        val options = JobOptions.default.withMaxAttempts(3).retryingAfter(1.milli)
        for {
          result <- rig.client.submit(doomed, "one", options)
          _ <- rig.retryingWorker(all).step
          first <- result.state
          _ <- IO.sleep(20.millis)
          _ <- rig.retryingWorker(all).step
          second <- result.state
          _ <- IO.sleep(20.millis)
          _ <- rig.retryingWorker(all).step
          held <- rig.recordOf(result.id)
          spent <- attempts.get
        } yield {
          assertEquals(first, JobState.Retry)
          assertEquals(second, JobState.Retry)
          assertEquals(held.map(_.state), Some(JobState.Failure))
          assertEquals(held.map(_.attempt), Some(3))
          assertEquals(spent, 3)
        }
      }
    }
  }

  test("a job that fails then succeeds reports the attempt that worked") {
    withRig { rig =>
      Ref.of[IO, Int](0).flatMap { attempts =>
        val eventually: Task[IO, String, String] =
          Task.of(TaskName("eventually"), Codecs.text, Codecs.text)(value =>
            attempts.updateAndGet(_ + 1).flatMap {
              case n if n < 3 => IO.raiseError[String](new RuntimeException("not yet"))
              case _ => IO.pure(value)
            }
          )
        val all = registry.register(eventually)
        val options = JobOptions.default.withMaxAttempts(5).retryingAfter(1.milli)
        for {
          result <- rig.client.submit(eventually, "one", options)
          _ <- List.range(0, 3).traverse_(_ => rig.retryingWorker(all).step *> IO.sleep(20.millis))
          out <- result.poll
          held <- rig.recordOf(result.id)
        } yield {
          assertEquals(out, Some("one"))
          assertEquals(held.map(_.attempt), Some(3))
        }
      }
    }
  }

  test("a failure the task does not retry for is final on its first attempt") {
    withRig { rig =>
      Ref.of[IO, Int](0).flatMap { attempts =>
        val fussy: Task[IO, String, String] =
          Task.retrying[IO, String, String](
            TaskName("fussy"),
            Codecs.text,
            Codecs.text,
            error => !error.isInstanceOf[IllegalArgumentException],
          )(_ =>
            attempts.update(_ + 1) *> IO.raiseError[String](new IllegalArgumentException("no"))
          )
        val all = registry.register(fussy)
        for {
          result <- rig.client.submit(fussy, "one", JobOptions.default.withMaxAttempts(5))
          _ <- rig.retryingWorker(all).step
          held <- rig.recordOf(result.id)
          spent <- attempts.get
        } yield {
          assertEquals(held.map(_.state), Some(JobState.Failure))
          assertEquals(held.map(_.attempt), Some(1))
          assertEquals(spent, 1)
        }
      }
    }
  }

  test("a failure the task does retry for is offered again") {
    withRig { rig =>
      Ref.of[IO, Int](0).flatMap { attempts =>
        val fussy: Task[IO, String, String] =
          Task.retrying[IO, String, String](
            TaskName("fussy"),
            Codecs.text,
            Codecs.text,
            error => !error.isInstanceOf[IllegalArgumentException],
          )(_ =>
            attempts.update(_ + 1) *> IO.raiseError[String](new IllegalStateException("later"))
          )
        val all = registry.register(fussy)
        val options = JobOptions.default.withMaxAttempts(2).retryingAfter(1.milli)
        for {
          result <- rig.client.submit(fussy, "one", options)
          _ <- rig.retryingWorker(all).step
          state <- result.state
          _ <- IO.sleep(20.millis)
          _ <- rig.retryingWorker(all).step
          spent <- attempts.get
        } yield {
          assertEquals(state, JobState.Retry)
          assertEquals(spent, 2)
        }
      }
    }
  }

  test("a job given a countdown is not offered before it elapses") {
    withRig { rig =>
      for {
        _ <- rig.client.submit(echo, "one", JobOptions.default.after(1.hour))
        immediately <- rig.step
        depth <- rig.admin.depth(destination)
      } yield {
        assertEquals(immediately, None)
        assertEquals(depth.getOrElse(1L), 1L, "a job waiting for its countdown was lost")
      }
    }
  }

  test("a job given a short countdown runs once it elapses") {
    withRig { rig =>
      for {
        result <- rig.client.submit(echo, "one", JobOptions.default.after(30.millis))
        early <- rig.step
        _ <- IO.sleep(60.millis)
        _ <- rig.step
        out <- result.poll
      } yield {
        assertEquals(early, None)
        assertEquals(out, Some("one"))
      }
    }
  }

  test("a job past its expiry is revoked and never runs") {
    withRig { rig =>
      Ref.of[IO, Boolean](false).flatMap { ran =>
        val watched: Task[IO, String, String] =
          Task.of(TaskName("watched"), Codecs.text, Codecs.text)(value => ran.set(true).as(value))
        val all = registry.register(watched)
        for {
          result <- rig.client.submit(watched, "one", JobOptions.default.expiringAfter(20.millis))
          _ <- IO.sleep(50.millis)
          _ <- rig.workerFor(all).step
          state <- result.state
          executed <- ran.get
          depth <- rig.admin.depth(destination)
        } yield {
          assertEquals(state, JobState.Revoked)
          assertEquals(executed, false)
          assertEquals(depth.getOrElse(0L), 0L)
        }
      }
    }
  }

  test("a job inside its expiry runs as usual") {
    withRig { rig =>
      for {
        result <- rig.client.submit(echo, "one", JobOptions.default.expiringAfter(1.hour))
        _ <- rig.step
        out <- result.poll
      } yield assertEquals(out, Some("one"))
    }
  }

  test("a paced worker takes jobs no faster than its rate allows") {
    withRig { rig =>
      for {
        _ <- List.range(0, 6).traverse_(n => rig.client.submit(echo, n.toString))
        paced <- Worker.paced(rig.consumer, perSecond = 40.0d, burst = 1)
        worker = Worker(paced, registry, rig.results)
        started <- IO.monotonic
        _ <- List.range(0, 4).traverse_(_ => worker.step)
        ended <- IO.monotonic
      } yield assert(
        ended - started >= 60.millis,
        s"four jobs at forty a second took only ${ended - started}",
      )
    }
  }

  /** The revocation stores. A bound tier may give its own. */
  def revocations: IO[Revocations[IO]] =
    (
      MemCache.of[IO, JobId, Revocation],
      MemCache.of[IO, Stamp, Revocation],
    ).mapN(Revocations(_, _))

  test("a revoked job is recorded revoked and never runs") {
    withRig { rig =>
      (Ref.of[IO, Boolean](false), revocations).tupled.flatMap { case (ran, revoked) =>
        val watched: Task[IO, String, String] =
          Task.of(TaskName("watched"), Codecs.text, Codecs.text)(value => ran.set(true).as(value))
        for {
          result <- rig.client.submit(watched, "one")
          _ <- revoked.revoke(result.id)
          worker <- Worker.overseen(rig.consumer, registry.register(watched), rig.results, revoked)
          _ <- worker.step
          state <- result.state
          executed <- ran.get
          depth <- rig.admin.depth(destination)
        } yield {
          assertEquals(state, JobState.Revoked)
          assertEquals(executed, false)
          assertEquals(depth.getOrElse(0L), 0L)
        }
      }
    }
  }

  test("a job whose revocation was lifted runs as usual") {
    withRig { rig =>
      revocations.flatMap { revoked =>
        for {
          result <- rig.client.submit(echo, "one")
          _ <- revoked.revoke(result.id)
          _ <- revoked.restore(result.id)
          worker <- Worker.overseen(rig.consumer, registry, rig.results, revoked)
          _ <- worker.step
          out <- result.poll
        } yield assertEquals(out, Some("one"))
      }
    }
  }

  test("a running job told to stop is stopped and recorded revoked") {
    withRig { rig =>
      (Ref.of[IO, Boolean](false), revocations).tupled.flatMap { case (cleaned, revoked) =>
        val endless: Task[IO, String, String] =
          Task.of(TaskName("endless"), Codecs.text, Codecs.text)(value =>
            IO.sleep(1.hour).as(value).onCancel(cleaned.set(true))
          )
        for {
          result <- rig.client.submit(endless, "one")
          worker <- Worker.overseen(rig.consumer, registry.register(endless), rig.results, revoked)
          running <- worker.step.start
          _ <- IO.sleep(60.millis)
          active <- worker.state.traverse(_.active)
          stopped <- worker.state.traverse(_.terminate(result.id))
          _ <- running.join
          state <- result.state
          tidied <- cleaned.get
          idle <- worker.state.traverse(_.active)
        } yield {
          assertEquals(active.map(_.map(_.id)), Some(List(result.id)))
          assertEquals(stopped, Some(true))
          assertEquals(state, JobState.Revoked)
          assertEquals(tidied, true)
          assertEquals(idle, Some(Nil))
        }
      }
    }
  }

  test("terminating a job no worker is holding says so") {
    withRig { rig =>
      revocations.flatMap { revoked =>
        Worker
          .overseen(rig.consumer, registry, rig.results, revoked)
          .flatMap(_.state.traverse(_.terminate(JobId("elsewhere"))))
          .map(stopped => assertEquals(stopped, Some(false)))
      }
    }
  }

  test("one stamp revokes every job that carries it") {
    withRig { rig =>
      (Ref.of[IO, Int](0), revocations).tupled.flatMap { case (ran, revoked) =>
        val counted: Task[IO, String, String] =
          Task.of(TaskName("counted"), Codecs.text, Codecs.text)(value =>
            ran.update(_ + 1).as(value)
          )
        val all = registry.register(counted)
        val stamp = Stamp("group", "g-1")
        val branch = List("a", "b", "c").map(value =>
          JobEnvelope(JobId(s"stamped-$value"), counted.name, Codecs.text.encode(value))
            .stamped(stamp)
        )
        val loose = JobEnvelope(JobId("loose"), counted.name, Codecs.text.encode("d"))
        for {
          _ <- branch.traverse_(job => rig.producer.send(job.message))
          _ <- rig.producer.send(loose.message)
          _ <- revoked.revokeStamped(stamp)
          worker <- Worker.overseen(rig.consumer, all, rig.results, revoked)
          _ <- worker.drain
          executed <- ran.get
          stampedStates <- branch.traverse(job => Results.state(rig.results, job.id))
          looseState <- Results.state(rig.results, loose.id)
        } yield {
          assertEquals(executed, 1)
          assertEquals(stampedStates, List.fill(3)(JobState.Revoked: JobState))
          assertEquals(looseState, JobState.Success)
        }
      }
    }
  }

  test("a stamp with another value revokes nothing") {
    withRig { rig =>
      revocations.flatMap { revoked =>
        val job = JobEnvelope(JobId("stamped"), echo.name, Codecs.text.encode("one"))
          .stamped(Stamp("group", "g-1"))
        for {
          _ <- rig.producer.send(job.message)
          _ <- revoked.revokeStamped(Stamp("group", "g-2"))
          worker <- Worker.overseen(rig.consumer, registry, rig.results, revoked)
          _ <- worker.step
          state <- Results.state(rig.results, job.id)
        } yield assertEquals(state, JobState.Success)
      }
    }
  }

  test("a stamp survives the journey to the worker") {
    val stamp = Stamp("group", "g-1")
    val job = JobEnvelope(JobId("j"), TaskName("t"), Codecs.text.encode("x")).stamped(stamp)
    val read = JobEnvelope.read(Envelope(MessageId("m"), job.message, 1))
    assertEquals(read.map(_.stamps), Right(Set(stamp)))
  }

  test("a worker states what it has done and holds nothing when idle") {
    withRig { rig =>
      revocations.flatMap { revoked =>
        for {
          worker <- Worker.overseen(rig.consumer, registry, rig.results, revoked)
          _ <- rig.client.submit(echo, "one")
          _ <- rig.client.submit(echo, "two")
          _ <- rig.client.submit(secretive, "three", JobOptions.default.acknowledgingEarly)
          _ <- worker.drain
          counts <- worker.state.traverse(_.counts)
          active <- worker.state.traverse(_.active)
          reserved <- worker.state.traverse(_.reserved)
          scheduled <- worker.state.traverse(_.scheduled)
        } yield {
          assertEquals(counts.map(_.received), Some(3L))
          assertEquals(counts.map(_.succeeded), Some(2L))
          assertEquals(counts.map(_.failed), Some(1L))
          assertEquals(active, Some(Nil))
          assertEquals(reserved, Some(Nil))
          assertEquals(scheduled, Some(Nil))
        }
      }
    }
  }

  test("a worker names the tasks it can run") {
    withRig { rig =>
      IO(assertEquals(rig.registry.names, Set(echo.name, double.name, secretive.name)))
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
