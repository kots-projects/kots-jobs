package kots.jobs

import cats.effect.{IO, Ref}
import kots.cache.mem.MemCache
import kots.messaging._
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** What a step says when the broker loses the delivery under a running job. */
final class DeliveryLossSuite extends CatsEffectSuite {

  private val slow: Task[IO, String, String] =
    Task.of(TaskName("slow"), Codecs.text, Codecs.text)(value => IO.sleep(5.seconds).as(value))

  private def stepped(holding: WorkerSettings => WorkerSettings): IO[(Either[Throwable, Option[Envelope[Array[Byte]]]], List[String])] =
    for {
      seen <- Ref.of[IO, List[String]](Nil)
      results <- MemCache.of[IO, JobId, JobRecord]
      job = JobEnvelope(JobId("j-1"), slow.name, Codecs.text.encode("x"), JobOptions.default)
      delivery = new Delivery[IO, Array[Byte]] {
        val envelope: Envelope[Array[Byte]] = Envelope(MessageId("m-1"), job.message, 1, redelivered = false)
        def ack: IO[Unit] = seen.update(_ :+ "ack")
        def reject: IO[Unit] = seen.update(_ :+ "reject")
        def release: IO[Unit] = seen.update(_ :+ "release")
        def deadLetter: IO[Unit] = seen.update(_ :+ "deadLetter")
        def extend(by: FiniteDuration): IO[Unit] = IO.unit
        def lost: Option[IO[Unit]] = Some(IO.sleep(50.millis))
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
      worker = Worker(consumer, Registry.empty[IO].register(slow), results, holding(WorkerSettings.default))
      outcome <- worker.step.attempt
      recorded <- seen.get
    } yield (outcome, recorded)

  test("a held job whose delivery is lost fails the step and settles nothing") {
    stepped(_.holdingFor(4.seconds)).map { case (outcome, recorded) =>
      assertEquals(outcome.left.toOption, Some(DeliveryLost("m-1")))
      assertEquals(recorded, Nil)
    }
  }

  test("an unheld job whose delivery is lost fails the step and settles nothing") {
    stepped(identity).map { case (outcome, recorded) =>
      assertEquals(outcome.left.toOption, Some(DeliveryLost("m-1")))
      assertEquals(recorded, Nil)
    }
  }
}
