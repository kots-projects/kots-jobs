package kots.jobs

import cats.effect.IO
import cats.syntax.all._
import kots.cache.mem.MemCache
import kots.messaging.{Backoff, ConsumerSettings, Decoder, Entropy}
import kots.messaging.mem.MemBroker
import munit.CatsEffectSuite

/** A handle reads its result through a decoder alone. */
final class DecodedHandleSuite extends CatsEffectSuite {

  private val destination = Dest.of("decoded")

  private val double: Task[IO, Int, Int] =
    Task.of(TaskName("double"), Codecs.number, Codecs.number)(n => IO.pure(n * 2))

  private val registry = Registry.empty[IO].register(double)

  private val labelled: Decoder[String] = (Codecs.number: Decoder[Int]).map(n => s"n$n")

  private def ran[A](work: (Client[IO], kots.cache.Cache[IO, JobId, JobRecord]) => IO[A]): IO[A] =
    (MemBroker.create[IO, Array[Byte]](Entropy.const[IO](0.5d)), MemCache.of[IO, JobId, JobRecord]).tupled.flatMap {
      case (broker, store) =>
        val settings = ConsumerSettings.default.withBackoff(Backoff.none)
        (broker.producer(destination), broker.consumer(destination, settings)).tupled.use { case (producer, consumer) =>
          JobIds.counting[IO]("decoded").flatMap { ids =>
            val client = Client(producer, destination, ids, store)
            work(client, store) <* Worker(consumer, registry, store).drain
          }
        }
    }

  test("a handle built from a mapped decoder reads the mapped result") {
    ran { (client, store) =>
      client.submit(double, 21).map(handle => (handle.id, store))
    }.flatMap { case (id, store) => new JobResult(id, labelled, store).poll }
      .assertEquals(Some("n42"))
  }

  test("a group built from a mapped decoder reads each mapped result") {
    ran { (client, store) =>
      List(1, 2).traverse(client.submit(double, _)).map(handles => (handles.map(_.id), store))
    }.flatMap { case (ids, store) => new GroupResult(ids, labelled, store).outcomes }
      .assertEquals(List(Some(Right("n2")), Some(Right("n4"))))
  }
}
