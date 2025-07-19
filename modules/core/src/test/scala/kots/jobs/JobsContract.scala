package kots.jobs

import cats.effect.IO
import cats.effect.kernel.{Ref, Resource}
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging._
import munit.CatsEffectSuite

/** What one contract case is given: a client, a worker's parts and a store. */
private[jobs] final case class Rig(
  client: Client[IO],
  consumer: Consumer[IO, Array[Byte]],
  producer: Producer[IO, Array[Byte]],
  results: Cache[IO, JobId, Array[Byte]],
  admin: Admin[IO],
  registry: Registry[IO],
) {
  def step: IO[Option[Envelope[Array[Byte]]]] = Worker.step(consumer, registry, results)

  def resultOf[B](id: JobId, codec: Codec[B]): IO[Option[B]] =
    results.get(id).map(_.flatMap(codec.decode(_).toOption))
}

/** The suite every broker and store pair this project runs on must pass. */
abstract class JobsContract extends CatsEffectSuite {

  /** A broker and a result store, built together and torn down together. */
  def pair: Resource[IO, (Broker[IO, Array[Byte]], Cache[IO, JobId, Array[Byte]])]

  private val destination = Destination("jobs")
  private val settings = ConsumerSettings.default.withBackoff(Backoff.none)

  private val echo: Task[IO, String, String] =
    Task.of(TaskName("echo"), Codecs.text, Codecs.text)(IO.pure)

  private val double: Task[IO, Int, Int] =
    Task.of(TaskName("double"), Codecs.number, Codecs.number)(n => IO.pure(n * 2))

  private val registry: Registry[IO] = Registry.empty[IO].register(echo).register(double)

  private def rig: Resource[IO, Rig] =
    pair.flatMap { case (broker, results) =>
      (broker.producer(destination), broker.consumer(destination, settings)).tupled.evalMap {
        case (producer, consumer) =>
          JobIds.counting[IO]("job").map(ids =>
            Rig(Client(producer, ids), consumer, producer, results, broker.admin, registry)
          )
      }
    }

  private def withRig(body: Rig => IO[Unit]): IO[Unit] = rig.use(body)

  test("a submitted job runs and its typed result is readable") {
    withRig { rig =>
      for {
        id <- rig.client.submit(echo, "one")
        _ <- rig.step
        out <- rig.resultOf(id, Codecs.text)
      } yield assertEquals(out, Some("one"))
    }
  }

  test("each submitted job gets its own identity and its own result") {
    withRig { rig =>
      for {
        first <- rig.client.submit(double, 21)
        second <- rig.client.submit(double, 50)
        _ <- Worker.drain(rig.consumer, registry, rig.results)
        one <- rig.resultOf(first, Codecs.number)
        two <- rig.resultOf(second, Codecs.number)
      } yield {
        assertNotEquals(first, second)
        assertEquals(one, Some(42))
        assertEquals(two, Some(100))
      }
    }
  }

  test("a job naming no registered task is parked and not tried again") {
    withRig { rig =>
      val stranger = JobEnvelope(JobId("stranger"), TaskName("absent"), Codecs.text.encode("x"))
      for {
        _ <- rig.producer.send(stranger.message)
        _ <- rig.step
        again <- rig.step
        stored <- rig.results.get(JobId("stranger"))
      } yield {
        assertEquals(again, None)
        assertEquals(stored, None)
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
        stored <- rig.results.get(JobId("poison"))
      } yield {
        assertEquals(again, None)
        assertEquals(stored, None)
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
        for {
          _ <- rig.producer.send(job.message)
          _ <- Worker.step(rig.consumer, withFlaky, rig.results)
          first <- rig.results.get(JobId("flaky-1"))
          _ <- Worker.step(rig.consumer, withFlaky, rig.results)
          second <- rig.resultOf(JobId("flaky-1"), Codecs.text)
          spent <- attempts.get
        } yield {
          assertEquals(first, None)
          assertEquals(second, Some("two"))
          assertEquals(spent, 2)
        }
      }
    }
  }

  test("a drained destination hands out nothing and reports no depth") {
    withRig { rig =>
      for {
        _ <- rig.client.submit(echo, "one")
        taken <- Worker.drain(rig.consumer, registry, rig.results)
        depth <- rig.admin.depth(destination)
      } yield {
        assertEquals(taken, 1)
        assertEquals(depth.getOrElse(0L), 0L)
      }
    }
  }
}
