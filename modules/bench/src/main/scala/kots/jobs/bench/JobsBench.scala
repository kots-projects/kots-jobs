package kots.jobs.bench

import cats.effect.{ExitCode, IO, IOApp}
import cats.syntax.all._
import kots.jobs._
import kots.jobs.mem.MemJobs
import kots.messaging.{Backoff, Codec, ConsumerSettings, Destination}

import scala.concurrent.duration._

/** What the in-process path costs against a bare fiber doing the same work.
  * It reports; nothing here asserts a number. */
object JobsBench extends IOApp {

  private val settings = ConsumerSettings.default.withBackoff(Backoff.none)
  private val jobs = 2000

  private val noop: Task[IO, String, String] =
    Task.of(TaskName("noop"), Codec.utf8, Codec.utf8)(IO.pure)

  private def timed[A](what: String)(work: IO[A]): IO[Unit] =
    for {
      started <- IO.monotonic
      _ <- work
      ended <- IO.monotonic
      took = ended - started
      each = took.toNanos / jobs
    } yield println(f"$what%-34s ${took.toMillis}%6d ms  $each%8d ns each")

  private val throughJobs: IO[Unit] =
    (IO.fromEither(Destination.parse("bench")), MemJobs.create[IO]).tupled.flatMap { case (destination, (broker, store)) =>
      (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
        case (producer, consumer) =>
          val worker = Worker(consumer, Registry.empty[IO].register(noop), store)
          for {
            ids <- JobIds.counting[IO]("bench")
            client = Client(producer, destination, ids, store)
            _ <- List.range(0, jobs).traverse_(n => client.submit(noop, s"job-$n"))
            _ <- worker.drain
          } yield ()
      }
    }

  private val throughFibers: IO[Unit] =
    List.range(0, jobs).traverse_(n => IO.pure(s"job-$n").start.flatMap(_.joinWithNever))

  private val throughQueue: IO[Unit] =
    (IO.fromEither(Destination.parse("bench")), MemJobs.create[IO]).tupled.flatMap { case (destination, (broker, _)) =>
      (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
        case (producer, consumer) =>
          List.range(0, jobs).traverse_(n =>
            producer.send(kots.messaging.Message.of(s"job-$n".getBytes("UTF-8"))) *>
              consumer.receive.flatMap(_.traverse_(_.ack))
          )
      }
    }

  def run(args: List[String]): IO[ExitCode] =
    for {
      _ <- IO(println(s"$jobs jobs, in process, one at a time"))
      _ <- timed("a bare fiber per job")(throughFibers)
      _ <- timed("a queue message per job")(throughQueue)
      _ <- timed("a job through the whole path")(throughJobs)
      _ <- IO.sleep(10.millis)
    } yield ExitCode.Success
}
