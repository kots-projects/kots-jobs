package kots.jobs.interop

import cats.effect.IO
import cats.syntax.all._
import kots.jobs._
import kots.jobs.mem.MemJobs
import kots.messaging.{Backoff, Codec, ConsumerSettings, Destination}
import munit.CatsEffectSuite
import zio.{Task => ZTask, Unsafe, ZIO, Runtime => ZRuntime}
import zio.interop.catz._

/** The same artifacts, driven from the other effect system. */
class ZioInteropSuite extends CatsEffectSuite {

  private val destination = Destination("interop")
  private val settings = ConsumerSettings.default.withBackoff(Backoff.none)

  private val double: Task[ZTask, Int, Int] =
    Task.of(TaskName("double"), Codecs.number, Codecs.number)(n => ZIO.succeed(n * 2))

  private val failing: Task[ZTask, Int, Int] =
    Task.of(TaskName("failing"), Codecs.number, Codecs.number)(_ =>
      ZIO.fail[Throwable](new IllegalStateException("no")): ZTask[Int]
    )

  private val registry = Registry.empty[ZTask].register(double).register(failing)

  private def run[A](work: ZTask[A]): IO[A] =
    IO.fromFuture(IO(Unsafe.unsafe { implicit unsafe =>
      ZRuntime.default.unsafe.runToFuture(work)
    }))

  private def rig[A](
    work: (Client[ZTask], Worker[ZTask], Worker[ZTask]) => ZTask[A]
  ): IO[A] =
    run(
      MemJobs.create[ZTask].flatMap { case (broker, store) =>
        (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
          case (producer, consumer) =>
            JobIds
              .counting[ZTask]("interop")
              .flatMap(ids =>
                work(
                  Client(producer, destination, ids, store),
                  Worker(consumer, registry, store),
                  Worker.retrying(consumer, producer, registry, store),
                )
              )
        }
      }
    )

  test("a job submitted and run from the other effect system gives its result") {
    rig { (client, worker, chaining) =>
      for {
        result <- client.submit(double, 21)
        _ <- worker.step
        out <- result.poll
      } yield assertEquals(out, Some(42))
    }
  }

  test("a job that fails there records its failure the same way") {
    rig { (client, worker, chaining) =>
      for {
        result <- client.submit(failing, 1, JobOptions.default.acknowledgingEarly)
        _ <- worker.step
        state <- result.state
        raised <- result.poll.either
      } yield {
        assertEquals(state, JobState.Failure)
        assertEquals(raised.left.toOption.map(_.getClass), Some(classOf[JobDidNotSucceed]))
      }
    }
  }

  test("a chain composed there runs there") {
    rig { (client, worker, chaining) =>
      val chain = Signature.of(double).andThen(Signature.of(double))
      for {
        result <- client.submit(chain, 5)
        _ <- chaining.drain
        _ <- chaining.drain
        out <- result.poll
      } yield assertEquals(out, Some(20))
    }
  }

  test("the core these artifacts come from knows about neither runtime") {
    IO(assert(Codec.utf8.decode(Codec.utf8.encode("one")).isRight))
  }
}
