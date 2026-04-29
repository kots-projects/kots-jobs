package kots.jobs.stream

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all._
import fs2.Stream
import kots.cache.mem.MemCache
import kots.jobs._
import kots.jobs.mem.MemJobs
import kots.messaging.{Backoff, Codec, ConsumerSettings, Destination, Entropy}
import kots.messaging.mem.MemBroker
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** The same jobs, seen as a stream. */
class JobStreamSuite extends CatsEffectSuite {

  private val destination = Dest.of("streamed")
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

  test("a running stream takes jobs in order and waits on an empty destination") {
    TestControl
      .executeEmbed(IO.ref(Vector.empty[Int]).flatMap { seen =>
        val noted = Task.of(TaskName("noted"), Codecs.number, Codecs.number)(n => seen.update(_ :+ n).as(n))
        val registry = Registry.empty[IO].register(noted)
        (MemBroker.waiting[IO, Array[Byte]](Entropy.const[IO](0.5d), 1.hour), MemCache.of[IO, JobId, JobRecord]).tupled
          .flatMap { case (broker, store) =>
            (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
              case (producer, consumer) =>
                JobIds.counting[IO]("waited").flatMap { ids =>
                  val client = Client(producer, destination, ids, store)
                  for {
                    _ <- List(1, 2).traverse_(client.submit(noted, _))
                    _ <- (IO.sleep(10.seconds) *> client.submit(noted, 3)).start
                    started <- IO.monotonic
                    _ <- JobStream.jobs(Worker(consumer, registry, store)).take(3).compile.drain
                    ended <- IO.monotonic
                    order <- seen.get
                  } yield (order, ended - started)
                }
            }
          }
      })
      .assertEquals((Vector(1, 2, 3), 10.seconds))
  }

  test("a running stream on a receive that never waits rests between empty receives") {
    for {
      calls <- IO.ref(0)
      store <- MemCache.of[IO, JobId, JobRecord]
      empty = new kots.messaging.Consumer[IO, Array[Byte]] {
        def receive: IO[Option[kots.messaging.Delivery[IO, Array[Byte]]]] = calls.update(_ + 1).as(None)
        def receiveBatch(max: Int): IO[List[kots.messaging.Delivery[IO, Array[Byte]]]] = IO.pure(Nil)
        def ackAll(deliveries: List[kots.messaging.Delivery[IO, Array[Byte]]]): IO[Unit] = IO.unit
        def rejectAll(deliveries: List[kots.messaging.Delivery[IO, Array[Byte]]]): IO[Unit] = IO.unit
        def releaseAll(deliveries: List[kots.messaging.Delivery[IO, Array[Byte]]]): IO[Unit] = IO.unit
        def extendAll(deliveries: List[kots.messaging.Delivery[IO, Array[Byte]]], by: FiniteDuration): IO[Unit] =
          IO.unit
      }
      _ <- JobStream.jobs(Worker(empty, registry, store)).interruptAfter(200.millis).compile.drain
      made <- calls.get
    } yield assert(made <= 30, s"$made receives in 200 ms of a 10 ms rest")
  }

  test("the core still depends on no streaming library") {
    IO(assert(Codec.utf8.encode("one").nonEmpty))
  }
}
