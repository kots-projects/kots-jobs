package kots.jobs

import cats.effect.{IO, Ref}
import cats.syntax.all._
import kots.cache.mem.MemCache
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** How a delivery is settled when its lease is lost. */
final class LeaseLossSuite extends CatsEffectSuite {

  private val slow: Task[IO, String, String] =
    Task.of(TaskName("slow"), Codecs.text, Codecs.text)(value => IO.sleep(5.seconds).as(value))

  private def settlements(options: JobOptions): IO[List[String]] =
    for {
      seen <- Ref.of[IO, List[String]](Nil)
      results <- MemCache.of[IO, JobId, JobRecord]
      job = JobEnvelope(JobId("j-1"), slow.name, Codecs.text.encode("x"), options)
      delivery = new Delivery[IO, Array[Byte]] {
        val envelope: Envelope[Array[Byte]] = Envelope(MessageId("m-1"), job.message, 1, redelivered = false)
        def ack: IO[Unit] = seen.update(_ :+ "ack")
        def reject: IO[Unit] = seen.update(_ :+ "reject")
        def release: IO[Unit] = seen.update(_ :+ "release")
        def deadLetter: IO[Unit] = seen.update(_ :+ "deadLetter")
        def extend(by: FiniteDuration): IO[Unit] = IO.raiseError(new RuntimeException("lost"))
        def lost: Option[IO[Unit]] = None
      }
      consumer = new Consumer[IO, Array[Byte]] {
        def receive: IO[Option[Delivery[IO, Array[Byte]]]] = IO.pure(Some(delivery))
        def receiveBatch(max: Int): IO[List[Delivery[IO, Array[Byte]]]] = IO.pure(Nil)
        def ackAll(deliveries: List[Delivery[IO, Array[Byte]]]): IO[Unit] = IO.unit
        def rejectAll(deliveries: List[Delivery[IO, Array[Byte]]]): IO[Unit] = IO.unit
        def releaseAll(deliveries: List[Delivery[IO, Array[Byte]]]): IO[Unit] = IO.unit
        def extendAll(deliveries: List[Delivery[IO, Array[Byte]]], by: FiniteDuration): IO[Unit] =
          IO.unit
      }
      worker = Worker(
        consumer,
        Registry.empty[IO].register(slow),
        results,
        WorkerSettings.default.holdingFor(100.millis),
      )
      _ <- worker.step.attempt
      recorded <- seen.get
    } yield recorded

  test("a delivery whose lease is lost on a rejecting job is settled once") {
    settlements(JobOptions.default.rejectingWhenLost).map(assertEquals(_, List("deadLetter")))
  }

  test("a delivery whose lease is lost on an ordinary job is settled once") {
    settlements(JobOptions.default).map(recorded => assertEquals(recorded.size, 1))
  }
}
