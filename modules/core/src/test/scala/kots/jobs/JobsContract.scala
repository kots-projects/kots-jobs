package kots.jobs

import cats.effect.IO
import cats.effect.kernel.{Deferred, Ref, Resource}
import cats.syntax.all._
import kots.cache.Cache
import kots.cache.mem.MemCache
import kots.messaging._
import munit.CatsEffectSuite

import java.time.{Instant, ZoneId}
import java.util.UUID

import scala.concurrent.duration._

/** What one contract case is given: a client, a worker's parts and a store. */
private[jobs] final case class Rig(
  broker: Broker[IO, Array[Byte]],
  destination: Destination,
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

  /** Steps until the stated number of jobs is handled or the deadline passes. */
  def work(jobs: Int = 1, within: FiniteDuration = 10.seconds): IO[Int] =
    IO.monotonic.flatMap { started =>
      def loop(done: Int): IO[Int] =
        if (done >= jobs) IO.pure(done)
        else
          step.flatMap {
            case Some(_) => loop(done + 1)
            case None =>
              IO.monotonic.flatMap(now =>
                if (now - started >= within) IO.pure(done) else IO.sleep(10.millis) *> loop(done)
              )
          }
      loop(0)
    }

  /** The same, for a worker built by the case itself. */
  def workWith(worker: Worker[IO], jobs: Int = 1, within: FiniteDuration = 10.seconds): IO[Int] =
    IO.monotonic.flatMap { started =>
      def loop(done: Int): IO[Int] =
        if (done >= jobs) IO.pure(done)
        else
          worker.step.flatMap {
            case Some(_) => loop(done + 1)
            case None =>
              IO.monotonic.flatMap(now =>
                if (now - started >= within) IO.pure(done) else IO.sleep(10.millis) *> loop(done)
              )
          }
      loop(0)
    }

  def workerFor(extra: Registry[IO]): Worker[IO] = Worker(consumer, extra, results)

  def retryingWorker(extra: Registry[IO]): Worker[IO] =
    Worker.retrying(consumer, producer, extra, results)

  def chainWorker(extra: Registry[IO]): Worker[IO] =
    Worker.retrying(consumer, producer, extra, results)

  def joiningWorker(extra: Registry[IO], barrier: Cache[IO, ChordId, ChordState]): Worker[IO] =
    Worker.joining(consumer, producer, extra, results, barrier)

  /** Waits until a handle is ready or the deadline passes. */
  def awaitReady[B](result: JobResult[IO, B], within: FiniteDuration): IO[Boolean] =
    IO.monotonic.flatMap { started =>
      def loop: IO[Boolean] =
        result.ready.flatMap {
          case true => IO.pure(true)
          case false =>
            IO.monotonic.flatMap(now =>
              if (now - started >= within) IO.pure(false) else IO.sleep(20.millis) *> loop
            )
        }
      loop
    }

  def capabilities: Capabilities = broker.capabilities

  /** A name no other case will use, so a shared store never collides. */
  def id(name: String): JobId = JobId(s"$name-${destination.name}")

  def stateOf(id: JobId): IO[JobState] = Results.state(results, id)

  def recordOf(id: JobId): IO[Option[JobRecord]] = Results.read(results, id)
}

/** The suite every broker and store pair this project runs on must pass. */
abstract class JobsContract extends CatsEffectSuite {

  /** A broker and a result store, built together and torn down together. */
  def pair: Resource[IO, (Broker[IO, Array[Byte]], Cache[IO, JobId, JobRecord])]

  private lazy val opened = ResourceSuiteLocalFixture("pair", pair)

  override def munitFixtures: Seq[munit.AnyFixture[_]] = List(opened)

  private val settings = ConsumerSettings.default.withBackoff(Backoff.none)

  /** Each case owns its destination and leaves none behind (R-24). */
  private def ownDestination: Resource[IO, Destination] = Resource.unit[IO].map(_ => Destination(s"jobs-${UUID.randomUUID()}"))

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
    for {
      held <- Resource.eval(IO(opened()))
      (broker, results) = held
      destination <- ownDestination
      _ <- Resource.make(broker.admin.declare(destination))(_ =>
        broker.admin.delete(destination).attempt.void *>
          broker.admin.delete(Destination(s"${destination.name}.delay")).attempt.void
      )
      producer <- broker.producer(destination)
      consumer <- broker.consumer(destination, settings)
      ids <- Resource.eval(JobIds.counting[IO](s"job-${UUID.randomUUID()}"))
    } yield Rig(
      broker,
      destination,
      Client(producer, destination, ids, results),
      consumer,
      producer,
      results,
      broker.admin,
      registry,
    )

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
      val stranger = JobEnvelope(rig.id("stranger"), TaskName("absent"), Codecs.text.encode("x"))
      for {
        _ <- rig.producer.send(stranger.message)
        _ <- rig.step
        again <- rig.step
        held <- rig.recordOf(rig.id("stranger"))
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
      val poison = JobEnvelope(rig.id("poison"), double.name, Codecs.text.encode("not a number"))
      for {
        _ <- rig.producer.send(poison.message)
        _ <- rig.step
        again <- rig.step
        held <- rig.recordOf(rig.id("poison"))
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
        val job = JobEnvelope(rig.id("flaky-1"), flaky.name, Codecs.text.encode("two"))
        val handle = new JobResult(rig.id("flaky-1"), Codecs.text, rig.results)
        for {
          _ <- rig.producer.send(job.message)
          _ <- rig.workerFor(withFlaky).step
          failed <- rig.stateOf(rig.id("flaky-1"))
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
      val id = rig.id("ranked")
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
      val id = rig.id("ranked-up")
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
        val id = rig.id("tracked")
        val watched: Task[IO, String, String] =
          Task.of(TaskName("watched"), Codecs.text, Codecs.text)(value =>
            Results.state(rig.results, id).flatMap(s => seen.set(Some(s))).as(value)
          )
        val job =
          JobEnvelope(id, watched.name, Codecs.text.encode("one"), JobOptions.default.trackingStarted)
        for {
          _ <- rig.producer.send(job.message)
          _ <- rig.workWith(rig.workerFor(registry.register(watched)))
          during <- seen.get
          after <- Results.state(rig.results, id)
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
        val id = rig.id("untracked")
        val quiet: Task[IO, String, String] =
          Task.of(TaskName("quiet"), Codecs.text, Codecs.text)(value =>
            Results.state(rig.results, id).flatMap(s => seen.set(Some(s))).as(value)
          )
        val job = JobEnvelope(id, quiet.name, Codecs.text.encode("one"))
        for {
          _ <- rig.producer.send(job.message)
          _ <- rig.workWith(rig.workerFor(registry.register(quiet)))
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
          left <- rig.admin.depth(rig.destination)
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
        _ <- rig.work()
        state <- result.state
        again <- rig.work()
      } yield {
        assertEquals(state, JobState.Failure)
        assertEquals(again, 1, "a late-acknowledged failure did not come back")
      }
    }
  }

  test("a job acknowledged early is gone even though it failed") {
    withRig { rig =>
      for {
        result <- rig.client.submit(secretive, "one", JobOptions.default.acknowledgingEarly)
        _ <- rig.work()
        state <- result.state
        again <- rig.step
      } yield {
        assertEquals(state, JobState.Failure)
        assertEquals(again, None, "an early-acknowledged failure came back")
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
      assume(rig.capabilities.has(Capability.LeaseExtension), "the broker has no lease to renew")
      val lease = 100.millis
      val slow: Task[IO, String, String] =
        Task.of(TaskName("slow"), Codecs.text, Codecs.text)(value => IO.sleep(400.millis).as(value))
      val held = ConsumerSettings.default.withBackoff(Backoff.none).withLease(lease)
      rig.broker.consumer(rig.destination, held).use { consumer =>
        for {
          result <- rig.client.submit(slow, "one")
          _ <- Worker(consumer, registry.register(slow), rig.results, WorkerSettings.default.holdingFor(lease)).step
          out <- result.poll
          depth <- rig.admin.depth(rig.destination)
        } yield {
          assertEquals(out, Some("one"))
          assertEquals(depth.getOrElse(0L), 0L)
        }
      }
    }
  }

  test("a job held past its lease without renewal is offered again") {
    withRig { rig =>
      assume(rig.capabilities.has(Capability.LeaseExtension), "the broker has no lease to lapse")
      val lease = 100.millis
      val slow: Task[IO, String, String] =
        Task.of(TaskName("slow"), Codecs.text, Codecs.text)(value => IO.sleep(400.millis).as(value))
      val held = ConsumerSettings.default.withBackoff(Backoff.none).withLease(lease)
      (rig.broker.consumer(rig.destination, held), rig.broker.consumer(rig.destination, held)).tupled.use {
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
        second <- rig.step
      } yield {
        assertEquals(immediately, None)
        assertEquals(second, None, "a job waiting for its countdown was handed out")
      }
    }
  }

  test("a job given a short countdown runs once it elapses") {
    withRig { rig =>
      for {
        result <- rig.client.submit(echo, "one", JobOptions.default.after(1.second))
        early <- rig.step
        _ <- rig.work(within = 30.seconds)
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
          depth <- rig.admin.depth(rig.destination)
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
          depth <- rig.admin.depth(rig.destination)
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
        val stamp = Stamp("group", s"g-1-${rig.destination.name}")
        val branch = List("a", "b", "c").map(value =>
          JobEnvelope(rig.id(s"stamped-$value"), counted.name, Codecs.text.encode(value))
            .stamped(stamp)
        )
        val loose = JobEnvelope(rig.id("loose"), counted.name, Codecs.text.encode("d"))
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
        val mine = Stamp("group", s"g-1-${rig.destination.name}")
        val other = Stamp("group", s"g-2-${rig.destination.name}")
        val job = JobEnvelope(rig.id("stamped"), echo.name, Codecs.text.encode("one")).stamped(mine)
        for {
          _ <- rig.producer.send(job.message)
          _ <- revoked.revokeStamped(other)
          worker <- Worker.overseen(rig.consumer, registry, rig.results, revoked)
          _ <- rig.workWith(worker)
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

  test("a routed task lands in its own destination and the default catches the rest") {
    withRig { rig =>
      val own = Destination(s"jobs-double-${UUID.randomUUID()}")
      val table = Routes.to(rig.destination).to(double.name, own)
      (JobIds.counting[IO]("routed"), rig.admin.declare(own)).tupled.flatMap { case (ids, _) =>
        (rig.broker.consumer(own, settings), Client.routed(rig.broker, table, ids, rig.results)).tupled
          .use { case (routed, client) =>
            for {
              _ <- client.submit(double, 21)
              _ <- client.submit(echo, "one")
              here <- rig.workWith(Worker(routed, registry, rig.results))
              there <- rig.work()
              _ <- rig.admin.delete(own).attempt
            } yield {
              assertEquals(here, 1, "the routed job never reached its own destination")
              assertEquals(there, 1, "the default destination did not catch the rest")
            }
          }
      }
    }
  }

  test("a table declares every destination it names and nothing else") {
    withRig { rig =>
      val table = Routes.to(rig.destination).to(double.name, Destination("jobs-double"))
      for {
        _ <- table.declare(rig.admin)
        one <- rig.admin.depth(rig.destination)
        two <- rig.admin.depth(Destination("jobs-double"))
        _ <- rig.admin.delete(Destination("jobs-double")).attempt
      } yield {
        assertEquals(table.destinations.map(_.name), Set(rig.destination.name, "jobs-double"))
        assertEquals(one.getOrElse(0L), 0L)
        assertEquals(two.getOrElse(0L), 0L)
      }
    }
  }

  test("a task naming no route goes to the default") {
    val table = Routes.to(Destination("jobs")).to(TaskName("other"), Destination("elsewhere"))
    assertEquals(table.of(TaskName("unlisted")).destination, Destination("jobs"))
    assertEquals(table.of(TaskName("other")).destination, Destination("elsewhere"))
  }

  test("a job carries the form its task writes and a worker reads it back") {
    withRig { rig =>
      val written: Task[IO, String, String] =
        new Task[IO, String, String] {
          val name = TaskName("written")
          val args = Codecs.text
          val result = Codecs.text
          override val contentType = ContentType.text
          def run(value: String) = IO.pure(value)
        }
      for {
        result <- rig.client.submit(written, "one")
        _ <- rig.workerFor(registry.register(written)).step
        out <- result.poll
      } yield assertEquals(out, Some("one"))
    }
  }

  test("a job written in a form the task will not read is parked, not run") {
    withRig { rig =>
      Ref.of[IO, Boolean](false).flatMap { ran =>
        val strict: Task[IO, String, String] =
          new Task[IO, String, String] {
            val name = TaskName("strict")
            val args = Codecs.text
            val result = Codecs.text
            override val contentType = ContentType.json
            def run(value: String) = ran.set(true).as(value)
          }
        val foreign = JobEnvelope(
          rig.id("foreign"),
          strict.name,
          Codecs.text.encode("one"),
          JobOptions.default,
          1,
          None,
          Set.empty,
          ContentType.text,
        )
        for {
          _ <- rig.producer.send(foreign.message)
          _ <- rig.workerFor(registry.register(strict)).step
          again <- rig.step
          held <- rig.recordOf(rig.id("foreign"))
          executed <- ran.get
        } yield {
          assertEquals(again, None)
          assertEquals(executed, false)
          assertEquals(held.map(_.state), Some(JobState.Rejected))
          assertEquals(
            held.flatMap(_.error).map(_.kind),
            Some(classOf[JobFailure.ContentTypeRefused].getName),
          )
        }
      }
    }
  }

  test("a priority a route states reaches the broker") {
    withRig { rig =>
      val table = Routes.to(rig.destination).to(echo.name, Route(rig.destination).withPriority(7))
      JobIds.counting[IO]("p").flatMap { ids =>
        Client.routed(rig.broker, table, ids, rig.results).use { client =>
          for {
            _ <- client.submit(echo, "one")
            taken <- rig.consumer.receive
            _ <- taken.traverse_(_.ack)
          } yield assertEquals(taken.flatMap(_.envelope.message.properties.priority), Some(7))
        }
      }
    }
  }

  private val shout: Task[IO, String, String] =
    Task.of(TaskName("shout"), Codecs.text, Codecs.text)(value => IO.pure(value.toUpperCase))

  private val measure: Task[IO, String, Int] =
    Task.of(TaskName("measure"), Codecs.text, Codecs.number)(value => IO.pure(value.length))

  test("a chain runs each step in order and the handle gives the last result") {
    withRig { rig =>
      val all = registry.register(shout).register(measure)
      val chain = Signature.of(echo).andThen(Signature.of(shout)).andThen(Signature.of(measure))
      for {
        result <- rig.client.submit(chain, "abcd")
        _ <- rig.workWith(rig.chainWorker(all), jobs = 3)
        out <- result.poll
      } yield assertEquals(out, Some(4))
    }
  }

  test("a chain gives every step its identity before the first one runs") {
    withRig { rig =>
      val chain = Signature.of(echo).andThen(Signature.of(shout))
      for {
        result <- rig.client.submit(chain, "one")
        before <- result.state
        _ <- rig.workWith(rig.chainWorker(registry.register(shout)), jobs = 2)
        out <- result.poll
      } yield {
        assertEquals(before, JobState.Pending)
        assertEquals(out, Some("ONE"))
      }
    }
  }

  test("a bound step ignores what the step before it produced") {
    withRig { rig =>
      val all = registry.register(shout)
      val chain = Signature.of(echo).andThen(Signature.of(shout, "fixed"))
      for {
        result <- rig.client.submit(chain, "ignored")
        _ <- rig.workWith(rig.chainWorker(all), jobs = 2)
        out <- result.poll
      } yield assertEquals(out, Some("FIXED"))
    }
  }

  test("a chain that fails stops and records the error against what is left") {
    withRig { rig =>
      val all = registry.register(shout)
      val chain = Signature
        .of(secretive)
        .withOptions(JobOptions.default.acknowledgingEarly.withMaxAttempts(1))
        .andThen(Signature.of(shout))
      for {
        result <- rig.client.submit(chain, "one")
        _ <- rig.workWith(rig.chainWorker(all))
        held <- rig.recordOf(result.id)
        ran <- rig.step
      } yield {
        assertEquals(held.map(_.state), Some(JobState.Failure))
        assertEquals(held.flatMap(_.error).map(_.kind), Some("java.lang.IllegalStateException"))
        assertEquals(ran, None, "a step after a failure was still run")
      }
    }
  }

  test("a chain survives the worker that started it") {
    withRig { rig =>
      val all = registry.register(shout)
      val chain = Signature.of(echo).andThen(Signature.of(shout))
      for {
        result <- rig.client.submit(chain, "one")
        _ <- rig.workWith(rig.chainWorker(all))
        _ <- rig.workWith(rig.chainWorker(all))
        out <- result.poll
      } yield assertEquals(out, Some("ONE"))
    }
  }

  test("a success callback is given what the job produced") {
    withRig { rig =>
      Ref.of[IO, Option[String]](None).flatMap { seen =>
        val watcher: Task[IO, String, String] =
          Task.of(TaskName("watcher"), Codecs.text, Codecs.text)(value =>
            seen.set(Some(value)).as(value)
          )
        val all = registry.register(watcher)
        val id = rig.id("with-callback")
        val job = JobEnvelope(
          id,
          echo.name,
          Codecs.text.encode("one"),
          JobOptions.default,
          1,
          None,
          Set.empty,
          echo.contentType,
          Nil,
          List(Step(rig.id("callback"), watcher.name, None, watcher.contentType)),
        )
        for {
          _ <- rig.producer.send(job.message)
          _ <- rig.workWith(rig.chainWorker(all), jobs = 2)
          got <- seen.get
        } yield assertEquals(got, Some("one"))
      }
    }
  }

  test("an error callback is given the failure and the success one is not run") {
    withRig { rig =>
      (Ref.of[IO, Option[JobError]](None), Ref.of[IO, Boolean](false)).tupled.flatMap {
        case (seen, good) =>
          val onError: Task[IO, JobError, String] =
            Task.of(TaskName("on-error"), Wire.jobError, Codecs.text)(error =>
              seen.set(Some(error)).as(error.kind)
            )
          val onGood: Task[IO, String, String] =
            Task.of(TaskName("on-good"), Codecs.text, Codecs.text)(value =>
              good.set(true).as(value)
            )
          val all = registry.register(onError).register(onGood)
          val job = JobEnvelope(
            rig.id("watched"),
            secretive.name,
            Codecs.text.encode("one"),
            JobOptions.default.acknowledgingEarly.withMaxAttempts(1),
            1,
            None,
            Set.empty,
            secretive.contentType,
            Nil,
            List(Step(rig.id("good"), onGood.name, None, onGood.contentType)),
            List(Step(rig.id("bad"), onError.name, None, onError.contentType)),
          )
          for {
            _ <- rig.producer.send(job.message)
            _ <- rig.workWith(rig.chainWorker(all), jobs = 2)
            failure <- seen.get
            ranGood <- good.get
          } yield {
            assertEquals(failure.map(_.kind), Some("java.lang.IllegalStateException"))
            assertEquals(ranGood, false, "the success callback ran for a failed job")
          }
      }
    }
  }

  test("a continuation survives the journey and an unreadable one carries nothing") {
    val steps = List(
      Step(JobId("a"), TaskName("one"), None, ContentType.text),
      Step(JobId("b"), TaskName("two"), Some("x".getBytes("UTF-8")), ContentType.json),
    )
    assertEquals(Continuation.read(Continuation.write(steps)).map(_.id), steps.map(_.id))
    assertEquals(Continuation.read(Continuation.write(steps))(1).args.map(_.toList), Some(List('x'.toByte)))
    assertEquals(Continuation.read(""), Nil)
    assertEquals(Continuation.read("not a continuation"), Nil)
  }

  /** The barrier a chord counts on. A bound tier may give its own. */
  def barrier: IO[Cache[IO, ChordId, ChordState]] = MemCache.of[IO, ChordId, ChordState]

  test("a group runs every member and reports what each produced") {
    withRig { rig =>
      val group = Group.of(double, List(1, 2, 3, 4))
      for {
        result <- rig.client.submit(group, 0)
        _ <- rig.work(jobs = 4)
        out <- result.outcomes
        ready <- result.ready
      } yield {
        assertEquals(result.size, 4)
        assertEquals(out, List(2, 4, 6, 8).map(n => Some(Right(n): Either[JobError, Int])))
        assertEquals(ready, true)
      }
    }
  }

  test("a partially failing group reports each member on its own") {
    withRig { rig =>
      val choosy: Task[IO, Int, Int] =
        Task.of(TaskName("choosy"), Codecs.number, Codecs.number)(n =>
          if (n == 2) IO.raiseError[Int](new IllegalStateException("not two")) else IO.pure(n)
        )
      val all = registry.register(choosy)
      val group = Group(
        List(1, 2, 3).map(n =>
          Signature
            .of(choosy, n)
            .withOptions(JobOptions.default.acknowledgingEarly.withMaxAttempts(1))
        ),
        choosy.result,
      )
      for {
        result <- rig.client.submit(group, 0)
        _ <- rig.workWith(rig.retryingWorker(all), jobs = 3)
        out <- result.outcomes
        ready <- result.ready
      } yield {
        assertEquals(out.map(_.map(_.isRight)), List(Some(true), Some(false), Some(true)))
        assertEquals(out(1).flatMap(_.left.toOption).map(_.kind), Some("java.lang.IllegalStateException"))
        assertEquals(ready, true)
      }
    }
  }

  test("a chord fires its callback once with every result in the group's order") {
    withRig { rig =>
      (Ref.of[IO, Int](0), barrier).tupled.flatMap { case (fired, counter) =>
        val joinUp: Task[IO, List[Int], Int] =
          Task.of(TaskName("join-up"), Wire.listOf(Codecs.number), Codecs.number)(values =>
            fired.update(_ + 1).as(values.sum)
          )
        val all = registry.register(joinUp)
        val chord = Group.of(double, List(1, 2, 3, 4)).andThen(Signature.of(joinUp))
        for {
          result <- rig.client.submit(chord, 0)
          _ <- rig.workWith(rig.joiningWorker(all, counter), jobs = 5)
          out <- result.poll
          times <- fired.get
        } yield {
          assertEquals(out, Some(20))
          assertEquals(times, 1, "the callback ran more than once")
        }
      }
    }
  }

  test("a chord of many members completing at once still fires once") {
    withRig { rig =>
      (Ref.of[IO, Int](0), barrier).tupled.flatMap { case (fired, counter) =>
        val members = 40
        val joinUp: Task[IO, List[Int], Int] =
          Task.of(TaskName("join-up"), Wire.listOf(Codecs.number), Codecs.number)(values =>
            fired.update(_ + 1).as(values.length)
          )
        val all = registry.register(joinUp)
        val chord = Group.of(double, List.range(1, members + 1)).andThen(Signature.of(joinUp))
        val settings = WorkerSettings.default.withConcurrency(8)
        for {
          result <- rig.client.submit(chord, 0)
          _ <- Worker
            .joining(rig.consumer, rig.producer, all, rig.results, counter, settings)
            .serve
            .use(_ => rig.awaitReady(result, within = 30.seconds))
          out <- result.poll
          times <- fired.get
        } yield {
          assertEquals(out, Some(members))
          assertEquals(times, 1, "a concurrent group fired its callback more than once")
        }
      }
    }
  }

  test("a chord whose members produce nothing new does not fire twice") {
    withRig { rig =>
      barrier.flatMap { counter =>
        val chord = ChordRef(ChordId("once"), 0, 1, Step(JobId("cb"), TaskName("t"), None, ContentType.default))
        for {
          first <- Barrier.arrive(counter, chord, "a".getBytes("UTF-8"))
          second <- Barrier.arrive(counter, chord, "a".getBytes("UTF-8"))
        } yield {
          assertEquals(first.map(_.length), Some(1))
          assertEquals(second, None, "the barrier completed a second time")
        }
      }
    }
  }

  test("chunks gives each batch of arguments its own job") {
    withRig { rig =>
      val total: Task[IO, List[Int], Int] =
        Task.of(TaskName("total"), Wire.listOf(Codecs.number), Codecs.number)(values =>
          IO.pure(values.sum)
        )
      val all = registry.register(total)
      val group = Group.chunks(total, List(1, 2, 3, 4, 5), size = 2)
      for {
        result <- rig.client.submit(group, Nil)
        _ <- rig.workWith(rig.workerFor(all), jobs = 3)
        out <- result.outcomes
      } yield {
        assertEquals(result.size, 3)
        assertEquals(out.flatMap(_.flatMap(_.toOption)), List(3, 7, 5))
      }
    }
  }

  test("a group of one task over many arguments is a map over them") {
    withRig { rig =>
      for {
        result <- rig.client.submit(Group.of(shout, List("a", "b", "c")), "")
        _ <- rig.workWith(rig.workerFor(registry.register(shout)), jobs = 3)
        out <- result.outcomes
      } yield assertEquals(out.flatMap(_.flatMap(_.toOption)), List("A", "B", "C"))
    }
  }

  test("a group's barrier round-trips through a text store") {
    val state = ChordState(3, Map(0 -> "a".getBytes("UTF-8"), 2 -> "c".getBytes("UTF-8")))
    val read = JobCodecs.chordState.decode(JobCodecs.chordState.encode(state))
    assertEquals(read.map(_.expected), Right(3))
    assertEquals(read.map(_.produced.keySet), Right(Set(0, 2)))
    assertEquals(read.map(_.inOrder.map(new String(_, "UTF-8"))), Right(List("a", "c")))
    assert(JobCodecs.chordState.decode("not a barrier").isLeft)
  }

  /** Where a beat remembers what it fired. A bound tier may give its own. */
  def runs: IO[Cache[IO, String, LastRun]] = MemCache.of[IO, String, LastRun]

  /** Where a beat's right to fire is held. A bound tier may give its own. */
  def leases: IO[Cache[IO, String, Lease]] = MemCache.of[IO, String, Lease]

  private def beat(rig: Rig, holder: String, settings: BeatSettings): IO[Beat[IO]] =
    (runs, leases).tupled.map { case (r, l) =>
      Beat(rig.client, r, l, ZoneId.of("UTC"), holder, settings)
    }

  private def beatSharing(
    rig: Rig,
    holder: String,
    settings: BeatSettings,
    shared: (Cache[IO, String, LastRun], Cache[IO, String, Lease]),
  ): Beat[IO] =
    Beat(rig.client, shared._1, shared._2, ZoneId.of("UTC"), holder, settings)

  test("a beat starts a new entry's clock rather than firing it at once") {
    withRig { rig =>
      val entry = Entry.of[IO, String, String]("fresh", Schedule.Every(1.hour), Signature.of(echo), "one")
      for {
        beating <- beat(rig, "one", BeatSettings.default)
        first <- beating.tick(List(entry))
        second <- beating.tick(List(entry))
      } yield {
        assertEquals(first, Nil, "a new entry fired before its first interval")
        assertEquals(second, Nil)
      }
    }
  }

  test("a beat fires an entry once it is due and publishes its job") {
    withRig { rig =>
      (runs, leases).tupled.flatMap { shared =>
        val beating = beatSharing(rig, "one", BeatSettings.default.holdingFor(10.seconds), shared)
        val entry = Entry.of[IO, String, String]("greet", Schedule.Every(1.hour), Signature.of(echo), "one")
        for {
          registered <- beating.tick(List(entry))
          now <- IO.realTimeInstant
          _ <- shared._1.put("greet", LastRun(now.minusSeconds(60), now.minusMillis(1)))
          fired <- beating.tick(List(entry))
          taken <- rig.work()
        } yield {
          assertEquals(registered, Nil, "a new entry fired before its first interval")
          assertEquals(fired, List("greet"))
          assertEquals(taken, 1)
        }
      }
    }
  }

  test("an entry does not fire twice inside one interval") {
    withRig { rig =>
      (runs, leases).tupled.flatMap { shared =>
        val beating = beatSharing(rig, "one", BeatSettings.default.holdingFor(10.seconds), shared)
        val entry = Entry.of[IO, String, String]("paced", Schedule.Every(1.hour), Signature.of(echo), "one")
        for {
          now <- IO.realTimeInstant
          _ <- shared._1.put("paced", LastRun(now.minusSeconds(60), now.minusMillis(1)))
          fired <- beating.tick(List(entry))
          again <- beating.tick(List(entry))
        } yield {
          assertEquals(fired, List("paced"))
          assertEquals(again, Nil, "an entry fired twice inside its interval")
        }
      }
    }
  }

  test("two beats over one schedule fire each tick once") {
    withRig { rig =>
      (runs, leases).tupled.flatMap { shared =>
        val settings = BeatSettings.default.holdingFor(10.seconds)
        val one = beatSharing(rig, "one", settings, shared)
        val two = beatSharing(rig, "two", settings, shared)
        val entry = Entry.of[IO, String, String]("shared", Schedule.Every(1.hour), Signature.of(echo), "one")
        for {
          now <- IO.realTimeInstant
          _ <- shared._1.put("shared", LastRun(now.minusSeconds(60), now.minusMillis(1)))
          a <- one.tick(List(entry))
          b <- two.tick(List(entry))
          taken <- rig.work(jobs = 1)
          more <- rig.step
        } yield {
          assertEquals(a, List("shared"), "the first beat did not fire")
          assertEquals(b, Nil, "the second beat fired the same tick")
          assertEquals(taken, 1)
          assertEquals(more, None, "a second job was published for one tick")
        }
      }
    }
  }

  test("a beat that gives up its lease lets another take over") {
    withRig { rig =>
      (runs, leases).tupled.flatMap { shared =>
        val settings = BeatSettings.default.holdingFor(10.seconds)
        val one = beatSharing(rig, "one", settings, shared)
        val two = beatSharing(rig, "two", settings, shared)
        for {
          first <- one.claim
          blocked <- two.claim
          _ <- one.release
          after <- two.claim
        } yield {
          assertEquals(first, true)
          assertEquals(blocked, false)
          assertEquals(after, true, "a released lease was not free to take")
        }
      }
    }
  }

  test("a lapsed lease is taken by whoever asks next") {
    withRig { rig =>
      (runs, leases).tupled.flatMap { shared =>
        val settings = BeatSettings.default.holdingFor(1.milli)
        val one = beatSharing(rig, "one", settings, shared)
        val two = beatSharing(rig, "two", settings, shared)
        for {
          first <- one.claim
          _ <- IO.sleep(30.millis)
          after <- two.claim
        } yield {
          assertEquals(first, true)
          assertEquals(after, true, "a lapsed lease was still held")
        }
      }
    }
  }

  test("a beat resumed after an outage fires once, not once per missed tick") {
    withRig { rig =>
      (runs, leases).tupled.flatMap { shared =>
        val settings = BeatSettings.default.holdingFor(10.seconds)
        val beating = beatSharing(rig, "one", settings, shared)
        val entry = Entry.of[IO, String, String]("hourly", Schedule.Cron.hourly(0), Signature.of(echo), "one")
        val longAgo = LastRun(Instant.parse("2020-01-01T00:00:00Z"), Instant.parse("2020-01-01T01:00:00Z"))
        for {
          _ <- shared._1.put("hourly", longAgo)
          fired <- beating.tick(List(entry))
          again <- beating.tick(List(entry))
          taken <- rig.work(jobs = 1)
          more <- rig.step
        } yield {
          assertEquals(fired, List("hourly"))
          assertEquals(again, Nil, "a gap fired once per missed tick")
          assertEquals(taken, 1)
          assertEquals(more, None)
        }
      }
    }
  }

  test("a beat that remembers its last run does not fire it again on restart") {
    withRig { rig =>
      (runs, leases).tupled.flatMap { shared =>
        val settings = BeatSettings.default.holdingFor(10.seconds)
        val before = beatSharing(rig, "one", settings, shared)
        val after = beatSharing(rig, "two", settings, shared)
        val entry = Entry.of[IO, String, String]("daily", Schedule.Every(1.hour), Signature.of(echo), "one")
        for {
          now <- IO.realTimeInstant
          _ <- shared._1.put("daily", LastRun(now.minusSeconds(60), now.minusMillis(1)))
          fired <- before.tick(List(entry))
          _ <- before.release
          restarted <- after.tick(List(entry))
          held <- shared._1.get("daily")
        } yield {
          assertEquals(fired, List("daily"))
          assertEquals(restarted, Nil, "a restarted beat fired what was already done")
          assert(held.isDefined, "the beat forgot what it fired")
        }
      }
    }
  }

  /** Where workers say they are running. A bound tier may give its own. */
  def presences: IO[Cache[IO, String, Presence]] = MemCache.of[IO, String, Presence]

  /** Where answers to control commands are left. */
  def answers: IO[Cache[IO, String, Reply]] = MemCache.of[IO, String, Reply]

  private final case class Desk(
    bus: ControlBus[IO],
    desk: ControlDesk[IO],
    adjustable: Adjustable[IO],
    worker: Worker[IO],
    name: String,
  )

  private def desk(rig: Rig, name: String): IO[Desk] =
    for {
      roster <- presences.map(Roster(_))
      replies <- answers
      revoked <- revocations
      adjustable <- Adjustable.create[IO](2)
      ids <- JobIds.counting[IO](s"control-${rig.destination.name}")
      control = Destination(s"${rig.destination.name}-control-$name")
      _ <- rig.admin.declare(control)
      now <- IO.realTimeInstant
      _ <- roster.announce(Presence(name, control, now))
      worker <- Worker.managed(
        rig.consumer,
        rig.producer,
        registry,
        rig.results,
        revoked,
        adjustable,
        None,
      )
      state = worker.state.getOrElse(fail("a managed worker has no state"))
      bus = ControlBus(rig.broker, roster, replies, ids)
      sitting = ControlDesk(name, rig.broker, replies, adjustable, state, registry, rig.results, Some(revoked), control)
    } yield Desk(bus, sitting, adjustable, worker, name)

  test("a worker answers a ping and its answer is the one asked for") {
    withRig { rig =>
      desk(rig, "alpha").flatMap { d =>
        for {
          told <- d.bus.tell(d.name, Command.Ping)
          taken <- d.desk.step.iterateUntil(_.isDefined)
          asking <- d.bus.ask(List(d.name), Command.Ping, 5.seconds).start
          _ <- d.desk.step.iterateUntil(_.isDefined)
          answers <- asking.joinWithNever
          _ <- rig.admin.delete(Destination(s"${rig.destination.name}-control-alpha")).attempt
        } yield {
          assertEquals(told, true, "a present worker was not reachable")
          assertEquals(taken, Some(Command.Ping: Command))
          assertEquals(answers, List(Answer("alpha", Some(Reply.Ok: Reply))))
        }
      }
    }
  }

  test("a worker that is not present is not asked and not waited for") {
    withRig { rig =>
      desk(rig, "beta").flatMap { d =>
        for {
          told <- d.bus.tell("nobody", Command.Ping)
          answers <- d.bus.ask(List("nobody"), Command.Ping, 100.millis)
          _ <- rig.admin.delete(Destination(s"${rig.destination.name}-control-beta")).attempt
        } yield {
          assertEquals(told, false)
          assertEquals(answers, Nil)
        }
      }
    }
  }

  test("a worker that does not answer is reported as silent, not as absent") {
    withRig { rig =>
      desk(rig, "gamma").flatMap { d =>
        for {
          answers <- d.bus.ask(List(d.name), Command.Ping, 150.millis)
          _ <- rig.admin.delete(Destination(s"${rig.destination.name}-control-gamma")).attempt
        } yield assertEquals(answers, List(Answer("gamma", None)))
      }
    }
  }

  test("every command a worker takes has its own answer") {
    withRig { rig =>
      desk(rig, "delta").flatMap { d =>
        for {
          ping <- d.desk.apply(Command.Ping)
          pool <- d.desk.apply(Command.PoolResize(5))
          size <- d.adjustable.poolSize
          rate <- d.desk.apply(Command.RateLimit(echo.name, Some(4.0d)))
          limit <- d.desk.apply(Command.TimeLimit(echo.name, Some(1.second), None))
          events <- d.desk.apply(Command.Events(false))
          enabled <- d.adjustable.eventsEnabled
          told <- d.adjustable.currentLimits
          revoke <- d.desk.apply(Command.Revoke(JobId("absent"), terminate = false))
          shutdown <- d.desk.apply(Command.Shutdown)
          stopping <- d.adjustable.stopping
          _ <- rig.admin.delete(Destination(s"${rig.destination.name}-control-delta")).attempt
        } yield {
          assertEquals(ping, Reply.Ok: Reply)
          assertEquals(pool, Reply.Ok: Reply)
          assertEquals(size, 5)
          assertEquals(rate, Reply.Ok: Reply)
          assertEquals(limit, Reply.Ok: Reply)
          assertEquals(events, Reply.Ok: Reply)
          assertEquals(enabled, false)
          assertEquals(told.rate.get(echo.name), Some(4.0d))
          assertEquals(told.soft.get(echo.name), Some(1.second))
          assertEquals(revoke, Reply.Ok: Reply)
          assertEquals(shutdown, Reply.Ok: Reply)
          assertEquals(stopping, true)
        }
      }
    }
  }

  test("inspection reads the worker's own state and not an estimate") {
    withRig { rig =>
      desk(rig, "epsilon").flatMap { d =>
        for {
          result <- rig.client.submit(echo, "one")
          _ <- rig.workWith(d.worker)
          active <- d.desk.apply(Command.Active)
          reserved <- d.desk.apply(Command.Reserved)
          scheduled <- d.desk.apply(Command.Scheduled)
          registered <- d.desk.apply(Command.Registered)
          stats <- d.desk.apply(Command.Stats)
          where <- d.desk.apply(Command.QueryJob(result.id))
          absent <- d.desk.apply(Command.QueryJob(JobId("never")))
          _ <- rig.admin.delete(Destination(s"${rig.destination.name}-control-epsilon")).attempt
        } yield {
          assertEquals(active, Reply.Jobs(Nil): Reply)
          assertEquals(reserved, Reply.Jobs(Nil): Reply)
          assertEquals(scheduled, Reply.Jobs(Nil): Reply)
          assertEquals(registered, Reply.Names(List("double", "echo", "secretive")): Reply)
          assertEquals(
            stats,
            Reply.Report(
              WorkerStats(
                WorkerCounts(1L, 1L, 0L, 0L, Map(echo.name -> 1L)),
                active = 0,
                reserved = 0,
                poolSize = 2,
                runningFor = stats match {
                  case Reply.Report(held) => held.runningFor
                  case _ => 0.millis
                },
              )
            ): Reply,
          )
          assertEquals(where, Reply.Where(Some(JobState.Success)): Reply)
          assertEquals(absent, Reply.Where(None): Reply)
        }
      }
    }
  }

  test("a worker told to stop stops taking jobs") {
    withRig { rig =>
      desk(rig, "zeta").flatMap { d =>
        for {
          _ <- d.adjustable.stop
          result <- rig.client.submit(echo, "one")
          _ <- d.worker.serve.use(_ => IO.sleep(150.millis))
          state <- result.state
          _ <- rig.admin.delete(Destination(s"${rig.destination.name}-control-zeta")).attempt
        } yield assertEquals(state, JobState.Pending, "a stopped worker still ran a job")
      }
    }
  }

  test("a rate a worker is given paces that task and no other") {
    withRig { rig =>
      Adjustable.create[IO](2).flatMap { adjustable =>
        for {
          _ <- adjustable.rateLimit(echo.name, Some(25.0d))
          started <- IO.monotonic
          _ <- List.range(0, 4).traverse_(_ => adjustable.paced(echo.name))
          paced <- IO.monotonic
          _ <- List.range(0, 4).traverse_(_ => adjustable.paced(double.name))
          free <- IO.monotonic
        } yield {
          assert(paced - started >= 100.millis, s"four at twenty-five a second took ${paced - started}")
          assert(free - paced < 50.millis, "a task with no rate was paced anyway")
        }
      }
    }
  }

  test("a command and its answer survive the journey") {
    val commands = List[Command](
      Command.Ping,
      Command.Shutdown,
      Command.PoolResize(4),
      Command.RateLimit(TaskName("t"), Some(2.5d)),
      Command.RateLimit(TaskName("t"), None),
      Command.TimeLimit(TaskName("t"), Some(1.second), Some(2.seconds)),
      Command.Revoke(JobId("j"), terminate = true),
      Command.Events(false),
      Command.Active,
      Command.Reserved,
      Command.Scheduled,
      Command.Registered,
      Command.Stats,
      Command.QueryJob(JobId("j")),
    )
    commands.foreach(command =>
      assertEquals(
        ControlCodec.command.decode(ControlCodec.command.encode(command)),
        Right(command),
      )
    )
    assert(ControlCodec.command.decode("invented".getBytes("UTF-8")).isLeft)
  }

  test("a worker tells the feed about everything a job goes through") {
    withRig { rig =>
      Ref.of[IO, List[JobEvent]](Nil).flatMap { seen =>
        val feed = Events.held(seen)
        for {
          revoked <- revocations
          adjustable <- Adjustable.create[IO](2)
          worker <- Worker.managed(
            rig.consumer,
            rig.producer,
            registry,
            rig.results,
            revoked,
            adjustable,
            None,
            feed,
            "alpha",
            WorkerSettings.default,
          )
          _ <- rig.client.telling(feed).submit(echo, "one")
          _ <- rig.workWith(worker)
          events <- seen.get
        } yield {
          val kinds = events.map(_.getClass.getSimpleName)
          assert(kinds.contains("Sent"), s"no sent event in $kinds")
          assert(kinds.contains("Received"), s"no received event in $kinds")
          assert(kinds.contains("Started"), s"no started event in $kinds")
          assert(kinds.contains("Succeeded"), s"no succeeded event in $kinds")
        }
      }
    }
  }

  test("a failing job and a revoked one each tell the feed their own event") {
    withRig { rig =>
      Ref.of[IO, List[JobEvent]](Nil).flatMap { seen =>
        val feed = Events.held(seen)
        for {
          revoked <- revocations
          adjustable <- Adjustable.create[IO](2)
          worker <- Worker.managed(
            rig.consumer,
            rig.producer,
            registry,
            rig.results,
            revoked,
            adjustable,
            None,
            feed,
            "alpha",
            WorkerSettings.default,
          )
          failing <- rig.client.submit(
            secretive,
            "one",
            JobOptions.default.acknowledgingEarly.withMaxAttempts(1),
          )
          _ <- rig.workWith(worker)
          good <- rig.client.submit(echo, "two")
          _ <- revoked.revoke(good.id)
          _ <- rig.workWith(worker)
          events <- seen.get
        } yield {
          val kinds = events.map(_.getClass.getSimpleName)
          assert(kinds.contains("Failed"), s"no failed event in $kinds")
          assert(kinds.contains("Revoked"), s"no revoked event in $kinds")
          assertEquals(failing.id.value.isEmpty, false)
        }
      }
    }
  }

  test("no event carries anything a job was given") {
    withRig { rig =>
      Ref.of[IO, List[JobEvent]](Nil).flatMap { seen =>
        val feed = Events.held(seen)
        val secret = "a-very-secret-argument"
        for {
          revoked <- revocations
          adjustable <- Adjustable.create[IO](2)
          worker <- Worker.managed(
            rig.consumer,
            rig.producer,
            registry,
            rig.results,
            revoked,
            adjustable,
            None,
            feed,
            "alpha",
            WorkerSettings.default,
          )
          _ <- rig.client.telling(feed).submit(echo, secret)
          _ <- rig.workWith(worker)
          events <- seen.get
        } yield {
          val written = events.map(EventCodec.write).mkString(" ")
          assert(!written.contains(secret), "an event carried the job's argument")
          assert(events.nonEmpty, "nothing was told to the feed")
        }
      }
    }
  }

  test("a worker told to stay quiet says nothing") {
    withRig { rig =>
      Ref.of[IO, List[JobEvent]](Nil).flatMap { seen =>
        val feed = Events.held(seen)
        for {
          revoked <- revocations
          adjustable <- Adjustable.create[IO](2)
          _ <- adjustable.enableEvents(false)
          worker <- Worker.managed(
            rig.consumer,
            rig.producer,
            registry,
            rig.results,
            revoked,
            adjustable,
            None,
            feed,
            "alpha",
            WorkerSettings.default,
          )
          _ <- rig.client.submit(echo, "one")
          _ <- rig.workWith(worker)
          events <- seen.get
        } yield assertEquals(events, Nil, "a quiet worker still told the feed")
      }
    }
  }

  test("a monitor built on the feed alone agrees with inspection") {
    withRig { rig =>
      val feedAt = Destination(s"${rig.destination.name}-events")
      for {
        _ <- rig.admin.declare(feedAt)
        out <- (rig.broker.producer(feedAt), rig.broker.consumer(feedAt, settings)).tupled.use {
          case (producer, consumer) =>
            val feed = Events.publishing[IO](producer)
            for {
              revoked <- revocations
              adjustable <- Adjustable.create[IO](2)
              worker <- Worker.managed(
                rig.consumer,
                rig.producer,
                registry,
                rig.results,
                revoked,
                adjustable,
                None,
                feed,
                "alpha",
                WorkerSettings.default,
              )
              result <- rig.client.telling(feed).submit(echo, "one")
              _ <- rig.workWith(worker)
              monitor <- Monitor.create[IO]
              read <- monitor.drain(consumer).iterateUntil(_ > 0)
              snapshot <- monitor.snapshot
              state <- result.state
              counts <- worker.state.traverse(_.counts)
            } yield {
              assert(read > 0, "the monitor read no events")
              assertEquals(snapshot.stateOf(result.id), state)
              assertEquals(snapshot.counts.received, counts.map(_.received).getOrElse(0L))
              assertEquals(snapshot.counts.succeeded, counts.map(_.succeeded).getOrElse(0L))
            }
        }
        _ <- rig.admin.delete(feedAt).attempt
      } yield out
    }
  }

  test("a monitor knows which workers are present from their events alone") {
    Monitor.create[IO].flatMap { monitor =>
      val at = Instant.parse("2026-01-01T00:00:00Z")
      for {
        _ <- monitor.apply(JobEvent.WorkerOnline("one", at))
        _ <- monitor.apply(JobEvent.WorkerOnline("two", at))
        _ <- monitor.apply(JobEvent.WorkerHeartbeat("one", at.plusSeconds(1)))
        _ <- monitor.apply(JobEvent.WorkerOffline("two", at.plusSeconds(2)))
        snapshot <- monitor.snapshot
      } yield assertEquals(snapshot.workersPresent, List("one"))
    }
  }

  test("a monitor never moves a job's state backwards") {
    Monitor.create[IO].flatMap { monitor =>
      val at = Instant.parse("2026-01-01T00:00:00Z")
      val id = JobId("j")
      val task = TaskName("t")
      for {
        _ <- monitor.apply(JobEvent.Succeeded(id, task, "one", at, 5L))
        _ <- monitor.apply(JobEvent.Started(id, task, "one", at.plusSeconds(1)))
        snapshot <- monitor.snapshot
      } yield assertEquals(snapshot.stateOf(id), JobState.Success)
    }
  }

  test("every event survives the journey and nonsense is refused") {
    val at = Instant.ofEpochMilli(1700000000000L)
    val id = JobId("j:1")
    val task = TaskName("t:1")
    val events = List[JobEvent](
      JobEvent.Sent(id, task, at),
      JobEvent.Received(id, task, "w:1", at),
      JobEvent.Started(id, task, "w:1", at),
      JobEvent.Succeeded(id, task, "w:1", at, 12L),
      JobEvent.Failed(id, task, "w:1", at, "java.lang.Exception"),
      JobEvent.Retried(id, task, "w:1", at, 2),
      JobEvent.Revoked(id, task, "w:1", at),
      JobEvent.Rejected(id, task, "w:1", at, "java.lang.Exception"),
      JobEvent.WorkerOnline("w:1", at),
      JobEvent.WorkerHeartbeat("w:1", at),
      JobEvent.WorkerOffline("w:1", at),
    )
    events.foreach(event =>
      assertEquals(EventCodec.event.decode(EventCodec.event.encode(event)), Right(event))
    )
    assert(EventCodec.parse("invented").isEmpty)
    assert(EventCodec.parse("sent:notatime:a:b::").isEmpty)
  }

  test("a beat left running fires without being ticked by hand") {
    withRig { rig =>
      (runs, leases).tupled.flatMap { shared =>
        val settings = BeatSettings.default.holdingFor(10.seconds).looking(20.millis)
        val beating = beatSharing(rig, "one", settings, shared)
        val entry = Entry.of[IO, String, String]("served", Schedule.Every(1.hour), Signature.of(echo), "one")
        for {
          now <- IO.realTimeInstant
          _ <- shared._1.put("served", LastRun(now.minusSeconds(60), now.minusMillis(1)))
          taken <- beating.serve(List(entry)).use(_ => rig.work(within = 10.seconds))
          held <- shared._2.get("beat")
        } yield {
          assertEquals(taken, 1, "a running beat published nothing")
          assertEquals(held, None, "a released beat kept its lease")
        }
      }
    }
  }

  test("a worker that announces itself is present, and absent once it stops") {
    withRig { rig =>
      presences.map(Roster(_)).flatMap { roster =>
        val presence = Presence("announcer", rig.destination, java.time.Instant.EPOCH)
        for {
          during <- Roster
            .announcing(roster, presence, 20.millis)
            .use(_ => IO.sleep(50.millis) *> roster.present(List("announcer")))
          after <- roster.present(List("announcer"))
        } yield {
          assertEquals(during.map(_.worker), List("announcer"))
          assert(during.headOption.exists(_.beatingAt.isAfter(java.time.Instant.EPOCH)), "it never beat")
          assertEquals(after, Nil, "a worker that stopped is still listed")
        }
      }
    }
  }

  test("a control desk left running answers without being stepped by hand") {
    withRig { rig =>
      desk(rig, "served").flatMap { d =>
        for {
          answers <- d.desk.serve.use(_ => d.bus.ask(List(d.name), Command.Ping, 10.seconds))
          _ <- rig.admin.delete(Destination(s"${rig.destination.name}-control-served")).attempt
        } yield assertEquals(answers, List(Answer("served", Some(Reply.Ok: Reply))))
      }
    }
  }

  test("a group can be joined, and a member that failed raises there") {
    withRig { rig =>
      val group = Group.ofAll(
        Codecs.number,
        List(1, 2, 3).map(n => Signature.of(double, n)),
      )
      for {
        result <- rig.client.submit(group, 0)
        states <- result.states
        _ <- rig.work(jobs = 3)
        joined <- result.join(10.seconds, 10.millis)
        _ <- result.forget
        after <- result.states
      } yield {
        assertEquals(states, List.fill(3)(JobState.Pending: JobState))
        assertEquals(joined, List(2, 4, 6))
        assertEquals(after, List.fill(3)(JobState.Pending: JobState), "forgetting left records behind")
      }
    }
  }

  test("a group whose member failed raises when it is joined") {
    withRig { rig =>
      val group = Group.ofAll(
        Codecs.text,
        List(
          Signature.of(echo, "one"),
          Signature
            .of(secretive, "two")
            .withOptions(JobOptions.default.acknowledgingEarly.withMaxAttempts(1)),
        ),
      )
      for {
        result <- rig.client.submit(group, "")
        _ <- rig.workWith(rig.retryingWorker(registry), jobs = 2)
        raised <- result.join(5.seconds, 10.millis).attempt
        outcomes <- result.outcomes
      } yield {
        assertEquals(raised.left.toOption.map(_.getClass), Some(classOf[JobDidNotSucceed]))
        assertEquals(outcomes.map(_.map(_.isRight)), List(Some(true), Some(false)))
      }
    }
  }

  test("a feed told to two places tells both of them") {
    Ref.of[IO, List[JobEvent]](Nil).flatMap { first =>
      Ref.of[IO, List[JobEvent]](Nil).flatMap { second =>
        val feed = Events.both(Events.held(first), Events.held(second))
        val event = JobEvent.WorkerOnline("w", java.time.Instant.EPOCH)
        for {
          _ <- feed.emit(event)
          one <- first.get
          two <- second.get
        } yield {
          assertEquals(one, List(event))
          assertEquals(two, List(event))
        }
      }
    }
  }

  test("a feed that does nothing does nothing") {
    Events.noop[IO].emit(JobEvent.WorkerOnline("w", java.time.Instant.EPOCH)).map(out => assertEquals(out, ()))
  }

  test("an ignored job that fails still records the failure when told to") {
    withRig { rig =>
      val options = JobOptions.default.ignoringResult.storingErrors.acknowledgingEarly.withMaxAttempts(1)
      for {
        result <- rig.client.submit(secretive, "one", options)
        _ <- rig.workWith(rig.retryingWorker(registry))
        held <- rig.recordOf(result.id)
        quiet <- rig.client.submit(echo, "two", JobOptions.default.ignoringResult.storingErrors)
        _ <- rig.work()
        nothing <- rig.recordOf(quiet.id)
      } yield {
        assertEquals(held.map(_.state), Some(JobState.Failure))
        assertEquals(nothing, None, "a successful ignored job recorded something")
      }
    }
  }

  test("a job told to keep its failure is not offered again") {
    withRig { rig =>
      val options = JobOptions.default.acknowledgingFailure.withMaxAttempts(1)
      for {
        result <- rig.client.submit(secretive, "one", options)
        _ <- rig.workWith(rig.retryingWorker(registry))
        state <- result.state
        again <- rig.step
      } yield {
        assertEquals(state, JobState.Failure)
        assertEquals(again, None, "a job told to keep its failure came back")
      }
    }
  }

  test("a job told to keep a timeout is not offered again") {
    withRig { rig =>
      val endless: Task[IO, String, String] =
        Task.of(TaskName("endless"), Codecs.text, Codecs.text)(_ => IO.never[String])
      val options =
        JobOptions.default.acknowledgingTimeout.withMaxAttempts(1).withHardTimeLimit(40.millis)
      for {
        result <- rig.client.submit(endless, "one", options)
        _ <- rig.workWith(rig.retryingWorker(registry.register(endless)))
        held <- rig.recordOf(result.id)
        again <- rig.step
      } yield {
        assertEquals(held.flatMap(_.error).map(_.kind), Some(classOf[TimeLimitExceeded].getName))
        assertEquals(again, None, "a job told to keep its timeout came back")
      }
    }
  }

  test("a job may not start before the moment it names") {
    withRig { rig =>
      for {
        now <- IO.realTime
        result <- rig.client.submit(echo, "one", JobOptions.default.notBefore(now + 1.hour))
        _ <- rig.workWith(rig.retryingWorker(registry))
        state <- result.state
      } yield assertEquals(state, JobState.Pending, "a job ran before the moment it named")
    }
  }

  test("a job whose moment has passed runs at once") {
    withRig { rig =>
      for {
        now <- IO.realTime
        result <- rig.client.submit(echo, "one", JobOptions.default.notBefore(now - 1.minute))
        _ <- rig.work()
        out <- result.poll
      } yield assertEquals(out, Some("one"))
    }
  }

  test("a caller may name a job's identity and carry its own headers") {
    withRig { rig =>
      val job = JobEnvelope(rig.id("chosen"), echo.name, Codecs.text.encode("one"))
        .carrying("tenant", "acme")
        .carrying("trace", "t-1")
      for {
        _ <- rig.producer.send(job.message)
        taken <- rig.consumer.receive
        read = taken.map(_.envelope).map(JobEnvelope.read)
        _ <- taken.traverse_(_.ack)
      } yield {
        assertEquals(read.map(_.map(_.id)), Some(Right(rig.id("chosen"))))
        assertEquals(
          read.map(_.map(_.headers)),
          Some(Right(Map("tenant" -> "acme", "trace" -> "t-1"))),
        )
      }
    }
  }

  test("more than one callback of each kind runs") {
    withRig { rig =>
      Ref.of[IO, List[String]](Nil).flatMap { seen =>
        def watcher(label: String): Task[IO, String, String] =
          Task.of(TaskName(s"watch-$label"), Codecs.text, Codecs.text)(value =>
            seen.update(_ :+ label).as(value)
          )
        val first = watcher("one")
        val second = watcher("two")
        val all = registry.register(first).register(second)
        val job = JobEnvelope(
          rig.id("many"),
          echo.name,
          Codecs.text.encode("x"),
          JobOptions.default,
          1,
          None,
          Set.empty,
          echo.contentType,
          Nil,
          List(
            Step(rig.id("cb1"), first.name, None, first.contentType),
            Step(rig.id("cb2"), second.name, None, second.contentType),
          ),
        )
        for {
          _ <- rig.producer.send(job.message)
          _ <- rig.workWith(rig.chainWorker(all), jobs = 3)
          ran <- seen.get
        } yield assertEquals(ran.sorted, List("one", "two"))
      }
    }
  }

  test("the ninth state ranks where the reference ranks one it does not know") {
    assertEquals(JobState.byName("ignored"), Some(JobState.Ignored: JobState))
    assert(JobState.Failure.supersedes(JobState.Ignored), "failure should outrank ignored")
    assert(JobState.Ignored.supersedes(JobState.Revoked), "ignored should outrank revoked")
    assertEquals(JobState.all.length, 9)
    assertEquals(JobState.ready, Set[JobState](JobState.Success, JobState.Failure, JobState.Revoked))
    assertEquals(JobState.propagating, Set[JobState](JobState.Failure, JobState.Revoked))
    assert(JobState.unready.contains(JobState.Pending))
    assert(JobState.exceptional.contains(JobState.Retry))
    assert(JobState.ready.intersect(JobState.unready).isEmpty, "a state is ready or it is not")
  }

  test("a task that asks to be tried again is, whatever its retryable says") {
    withRig { rig =>
      Ref.of[IO, Int](0).flatMap { attempts =>
        val insistent: Task[IO, String, String] =
          Task.retrying[IO, String, String](
            TaskName("insistent"),
            Codecs.text,
            Codecs.text,
            _ => false,
          )(value =>
            attempts.updateAndGet(_ + 1).flatMap {
              case 1 => IO.raiseError[String](JobRetryAsked.after(1.milli))
              case _ => IO.pure(value)
            }
          )
        val all = registry.register(insistent)
        for {
          result <- rig.client.submit(insistent, "one", JobOptions.default.withMaxAttempts(3))
          _ <- rig.workWith(rig.retryingWorker(all))
          asked <- result.state
          _ <- IO.sleep(30.millis)
          _ <- rig.workWith(rig.retryingWorker(all))
          out <- result.poll
          ran <- attempts.get
        } yield {
          assertEquals(asked, JobState.Retry, "a task that asked to retry was failed")
          assertEquals(out, Some("one"))
          assertEquals(ran, 2)
        }
      }
    }
  }

  test("a task that asks to be tried again past its budget finally fails") {
    withRig { rig =>
      val doomed: Task[IO, String, String] =
        Task.of(TaskName("doomed"), Codecs.text, Codecs.text)(_ =>
          IO.raiseError[String](JobRetryAsked.because(new IllegalStateException("never")))
        )
      val all = registry.register(doomed)
      for {
        result <- rig.client.submit(doomed, "one", JobOptions.default.withMaxAttempts(1))
        _ <- rig.workWith(rig.retryingWorker(all))
        held <- rig.recordOf(result.id)
      } yield assertEquals(held.map(_.state), Some(JobState.Failure))
    }
  }

  test("a failure carries the worker's stack only where a worker was asked for it") {
    withRig { rig =>
      val settings = WorkerSettings.default.tracing(6)
      for {
        quiet <- rig.client.submit(secretive, "one", JobOptions.default.acknowledgingEarly.withMaxAttempts(1))
        _ <- rig.workWith(rig.retryingWorker(registry))
        without <- rig.recordOf(quiet.id)
        loud <- rig.client.submit(secretive, "two", JobOptions.default.acknowledgingEarly.withMaxAttempts(1))
        _ <- rig.workWith(Worker.retrying(rig.consumer, rig.producer, registry, rig.results, settings))
        with_ <- rig.recordOf(loud.id)
      } yield {
        assertEquals(without.flatMap(_.error).flatMap(_.trace), None, "a stack was disclosed unasked")
        assert(with_.flatMap(_.error).flatMap(_.trace).exists(_.nonEmpty), "no stack was recorded")
      }
    }
  }

  test("a group is counted, saved and restored by name") {
    withRig { rig =>
      MemCache.of[IO, String, List[JobId]].flatMap { groups =>
        val group = Group.of(double, List(1, 2, 3))
        for {
          result <- rig.client.submit(group, 0)
          before <- result.completedCount
          _ <- result.save(groups, "nightly")
          _ <- rig.work(jobs = 3)
          after <- result.completedCount
          restored <- GroupResult.restore(groups, "nightly", Codecs.number, rig.results)
          joined <- restored.traverse(_.join(5.seconds, 10.millis))
          missing <- GroupResult.restore(groups, "never", Codecs.number, rig.results)
        } yield {
          assertEquals(before, 0)
          assertEquals(after, 3)
          assertEquals(joined, Some(List(2, 4, 6)))
          assertEquals(missing.isDefined, false)
        }
      }
    }
  }

  test("a worker released with a deadline gives up on what outlives it") {
    withRig { rig =>
      (Ref.of[IO, Boolean](false), Deferred[IO, Unit]).tupled.flatMap { case (cleaned, started) =>
        val endless: Task[IO, String, String] =
          Task.of(TaskName("endless"), Codecs.text, Codecs.text)(value =>
            (started.complete(()).attempt *> IO.sleep(1.hour).as(value))
              .onCancel(cleaned.set(true))
          )
        val settings = WorkerSettings.default.drainingWithin(60.millis)
        for {
          _ <- rig.client.submit(endless, "one")
          _ <- Worker(rig.consumer, registry.register(endless), rig.results, settings)
            .serve
            .use(_ => started.get.timeoutTo(20.seconds, IO.unit))
          tidied <- cleaned.get
        } yield assertEquals(tidied, true, "a drain with a deadline waited for ever")
      }
    }
  }

  test("a step adapted to another argument completes the work here") {
    withRig { rig =>
      val label: Task[IO, String, String] =
        Task.of(TaskName("label"), Codecs.text, Codecs.text)(value => IO.pure(s"[$value]"))
      val counted: Signature[IO, Int, String] = Signature.of(label).contramap[Int](n => s"n=$n")
      for {
        result <- rig.client.submit(counted, 7)
        _ <- rig.workWith(rig.workerFor(registry.register(label)))
        out <- result.poll
      } yield assertEquals(out, Some("[n=7]"))
    }
  }

  test("a chain joined to a chain runs every step of both") {
    withRig { rig =>
      val all = registry.register(shout)
      val first = Signature.of(echo).andThen(Signature.of(shout))
      val second = Signature.of(echo).andThen(Signature.of(echo))
      val joined = first.andThen(second)
      for {
        result <- rig.client.submit(joined, "one")
        _ <- rig.workWith(rig.chainWorker(all), jobs = 4)
        out <- result.poll
      } yield {
        assertEquals(joined.length, 4)
        assertEquals(out, Some("ONE"))
      }
    }
  }

  test("a stamp on a composition reaches every step of it") {
    withRig { rig =>
      val stamp = Stamp("branch", s"b-${rig.destination.name}")
      val chain = Signature.of(echo).andThen(Signature.of(shout)).stamped(stamp)
      val group = Group.of(double, List(1, 2)).stamped(stamp)
      assertEquals(chain.head.stamps, Set(stamp))
      assertEquals(chain.tailStamps, List(Set(stamp)))
      assertEquals(group.members.map(_.stamps), List(Set(stamp), Set(stamp)))
      IO.unit
    }
  }

  test("starmap gives each pair its own job") {
    withRig { rig =>
      val add: Task[IO, (Int, Int), Int] =
        Task.of(TaskName("add"), Codecs.pair, Codecs.number)(p => IO.pure(p._1 + p._2))
      val all = registry.register(add)
      for {
        result <- rig.client.submit(Group.starmap(add, List((1, 2), (3, 4))), (0, 0))
        _ <- rig.workWith(rig.workerFor(all), jobs = 2)
        out <- result.outcomes
      } yield assertEquals(out.flatMap(_.flatMap(_.toOption)), List(3, 7))
    }
  }

  test("a route a function decides is used before the table") {
    withRig { rig =>
      val own = Destination(s"routed-${UUID.randomUUID()}")
      val table = Routes
        .to(rig.destination)
        .routedBy(name => if (name == double.name) Some(Route(own)) else None)
        .including(Set(own))
      for {
        _ <- rig.admin.declare(own)
        ids <- JobIds.counting[IO]("by-router")
        taken <- (rig.broker.consumer(own, settings), Client.routed(rig.broker, table, ids, rig.results)).tupled
          .use { case (routed, client) =>
            for {
              _ <- client.submit(double, 21)
              _ <- client.submit(echo, "one")
              here <- rig.workWith(Worker(routed, registry, rig.results))
              there <- rig.work()
            } yield (here, there)
          }
        _ <- rig.admin.delete(own).attempt
      } yield {
        assertEquals(table.destinations.contains(own), true, "the router's destination is not declared")
        assertEquals(taken._1, 1, "the router's job did not reach its destination")
        assertEquals(taken._2, 1, "the default did not catch the rest")
      }
    }
  }

  test("a failure a task expects is recorded as expected") {
    withRig { rig =>
      val foreseen: Task[IO, String, String] =
        Task.expecting[IO, String, String](
          TaskName("foreseen"),
          Codecs.text,
          Codecs.text,
          _ => false,
          _.isInstanceOf[IllegalStateException],
        )(_ => IO.raiseError[String](new IllegalStateException("this happens")))
      val surprising: Task[IO, String, String] =
        Task.of(TaskName("surprising"), Codecs.text, Codecs.text)(_ =>
          IO.raiseError[String](new IllegalStateException("this does not"))
        )
      val all = registry.register(foreseen).register(surprising)
      val options = JobOptions.default.acknowledgingEarly.withMaxAttempts(1)
      for {
        known <- rig.client.submit(foreseen, "one", options)
        _ <- rig.workWith(rig.retryingWorker(all))
        unknown <- rig.client.submit(surprising, "two", options)
        _ <- rig.workWith(rig.retryingWorker(all))
        first <- rig.recordOf(known.id)
        second <- rig.recordOf(unknown.id)
      } yield {
        assertEquals(first.flatMap(_.error).map(_.expected), Some(true))
        assertEquals(second.flatMap(_.error).map(_.expected), Some(false))
        assertEquals(first.map(_.state), Some(JobState.Failure), "an expected failure is still a failure")
      }
    }
  }

  test("a chord whose body is a chain runs every step of the body") {
    withRig { rig =>
      (Ref.of[IO, Int](0), barrier).tupled.flatMap { case (fired, counter) =>
        val total: Task[IO, List[Int], Int] =
          Task.of(TaskName("total"), Wire.listOf(Codecs.number), Codecs.number)(values =>
            fired.update(_ + 1).as(values.sum)
          )
        val tenfold: Task[IO, Int, Int] =
          Task.of(TaskName("tenfold"), Codecs.number, Codecs.number)(n => IO.pure(n * 10))
        val all = registry.register(total).register(tenfold)
        val chord = Group
          .of(double, List(1, 2, 3))
          .andThen(Signature.of(total))
          .andThen(Signature.of(tenfold))
        for {
          result <- rig.client.submit(chord, 0)
          _ <- rig.workWith(rig.joiningWorker(all, counter), jobs = 5)
          out <- result.poll
          once <- fired.get
        } yield {
          assertEquals(chord.bodyLength, 2)
          assertEquals(out, Some(120), "the chord's body did not run to its end")
          assertEquals(once, 1, "the callback ran more than once")
        }
      }
    }
  }

  test("a drained destination hands out nothing and reports no depth") {
    withRig { rig =>
      for {
        _ <- rig.client.submit(echo, "one")
        taken <- rig.drain
        depth <- rig.admin.depth(rig.destination)
      } yield {
        assertEquals(taken, 1)
        assertEquals(depth.getOrElse(0L), 0L)
      }
    }
  }
}
