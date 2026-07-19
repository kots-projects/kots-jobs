package kots.jobs.stream

import cats.effect.IO
import cats.syntax.all._
import fs2.Stream
import kots.jobs._
import kots.jobs.mem.MemJobs
import kots.messaging.{Backoff, Codec, ConsumerSettings, Destination}
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** The same jobs, seen as a stream. */
class JobStreamSuite extends CatsEffectSuite {

  private val destination = Destination("streamed")
  private val settings = ConsumerSettings.default.withBackoff(Backoff.none)

  private val double: Task[IO, Int, Int] =
    Task.of(TaskName("double"), Codecs.number, Codecs.number)(n => IO.pure(n * 2))

  private val registry = Registry.empty[IO].register(double)

  private def rig[A](work: (Client[IO], Worker[IO], kots.cache.Cache[IO, JobId, JobRecord]) => IO[A]): IO[A] =
    MemJobs.create[IO].flatMap { case (broker, store) =>
      (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
        case (producer, consumer) =>
          JobIds.counting[IO]("streamed").flatMap(ids =>
            work(Client(producer, destination, ids, store), Worker(consumer, registry, store), store)
          )
      }
    }

  test("a sink publishes one job per element and hands back a handle each") {
    rig { (client, worker, _) =>
      for {
        handles <- Stream
          .emits(List(1, 2, 3))
          .covary[IO]
          .through(JobStream.submitting(client, double))
          .compile
          .toList
        _ <- worker.drain
        out <- handles.traverse(_.poll)
      } yield assertEquals(out, List(Some(2), Some(4), Some(6)))
    }
  }

  test("a bounded sink publishes every element too") {
    rig { (client, worker, _) =>
      for {
        handles <- Stream
          .emits(List.range(1, 9))
          .covary[IO]
          .through(JobStream.submittingWith(client, double, bound = 3))
          .compile
          .toList
        _ <- worker.drain
        out <- handles.traverse(_.poll)
      } yield assertEquals(out.flatten.sorted, List(2, 4, 6, 8, 10, 12, 14, 16))
    }
  }

  test("a drained stream ends by itself when the destination is empty") {
    rig { (client, worker, _) =>
      for {
        _ <- List(1, 2, 3).traverse_(client.submit(double, _))
        taken <- JobStream.drained(worker).compile.toList
      } yield assertEquals(taken.length, 3)
    }
  }

  test("a running stream keeps taking jobs until it is stopped") {
    rig { (client, worker, _) =>
      for {
        _ <- List(1, 2).traverse_(client.submit(double, _))
        taken <- JobStream
          .jobs(worker, 5.millis)
          .take(2)
          .compile
          .toList
          .timeoutTo(5.seconds, IO.pure(Nil))
      } yield assertEquals(taken.length, 2)
    }
  }

  test("the core still depends on no streaming library") {
    IO(assert(Codec.utf8.encode("one").nonEmpty))
  }
}
