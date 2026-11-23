package kots.jobs

import cats.effect.IO
import cats.effect.kernel.Ref
import cats.syntax.all._
import kots.cache.mem.MemCache
import kots.messaging.{Envelope, Message, MessageId, Producer, SendFailure}
import munit.CatsEffectSuite

import scala.concurrent.duration._

final class JobSuite extends CatsEffectSuite {

  private val task: Task[IO, String, String] =
    Task.of(TaskName("echo"), Codecs.text, Codecs.text)(IO.pure)

  private def recording(sent: Ref[IO, List[Message[Array[Byte]]]]): Producer[IO, Array[Byte]] =
    new Producer[IO, Array[Byte]] {

      def send(message: Message[Array[Byte]]): IO[MessageId] =
        sent.update(_ :+ message).as(MessageId("published"))

      def sendAfter(message: Message[Array[Byte]], delay: FiniteDuration): IO[MessageId] =
        send(message)

      def sendBatch(messages: List[Message[Array[Byte]]]): IO[List[Either[SendFailure, MessageId]]] =
        messages.traverse(message => send(message).map(Right(_)))
    }

  private def expiryOf(message: Message[Array[Byte]]): Option[FiniteDuration] =
    JobEnvelope.read(Envelope(MessageId("published"), message, 1)).toOption.flatMap(_.expiresAt)

  private def submitted[A](
    prefix: String,
    submit: Client[IO] => IO[A],
    receives: Int,
  ): IO[(List[Option[String]], List[Option[JobRecord]])] =
    for {
      broker <- Noop.broker[IO]
      results <- MemCache.of[IO, JobId, JobRecord]
      ids <- JobIds.counting[IO](prefix)
      carried <- (broker.producer(Noop.destination), broker.consumer(Noop.destination, Noop.settings)).tupled.use {
        case (producer, consumer) =>
          val client = Client(producer, Noop.destination, ids, results)
          for {
            _ <- submit(client)
            received <- List.range(0, receives).traverse(_ => consumer.receive)
          } yield received.map(_.flatMap(_.envelope.message.headers.get(JobOptions.ignoreResultHeader)))
      }
      stored <- List.range(1, receives + 1).traverse(index => results.get(JobId(s"$prefix-$index")))
    } yield (carried, stored)

  test("a chain told to ignore its result carries the flag and records nothing for its head") {
    submitted("chain", { client =>
      val head = Signature.of(task).withOptions(JobOptions.default.ignoringResult)
      client.submit(head.andThen(Signature.of(task)), "one")
    }, 1).map { case (carried, stored) =>
      assertEquals(carried, List(Some("true")))
      assertEquals(stored, List(None))
    }
  }

  test("a group told to ignore its result carries the flag and records nothing for its members") {
    submitted("group", { client =>
      val member = Signature.of(task).withOptions(JobOptions.default.ignoringResult)
      client.submit(Group.ofAll(Codecs.text, List(member, member)), "one")
    }, 2).map { case (carried, stored) =>
      assertEquals(carried, List(Some("true"), Some("true")))
      assertEquals(stored, List(None, None))
    }
  }

  test("published continuations, callbacks and chord callbacks carry the job's expiry") {
    for {
      sent <- Ref.of[IO, List[Message[Array[Byte]]]](Nil)
      results <- MemCache.of[IO, JobId, JobRecord]
      barrier <- MemCache.of[IO, ChordId, ChordState]
      expiry <- IO.realTime.map(_ + 1.hour)
      broker <- Noop.broker[IO]
      published <- broker.consumer(Noop.destination, Noop.settings).use { consumer =>
        val worker = Worker.joining(consumer, recording(sent), Registry.empty[IO].register(task), results, barrier)
        val step = Step(JobId("next"), task.name, None, task.contentType)
        val job = JobEnvelope(
          id = JobId("expiring"),
          task = task.name,
          args = Codecs.text.encode("one"),
          options = JobOptions.default,
          attempt = 1,
          expiresAt = Some(expiry),
          contentType = task.contentType,
          continuation = List(step),
          onSuccess = List(step.copy(id = JobId("watcher"))),
          chord = Some(ChordRef(ChordId("chord"), 0, 1, step.copy(id = JobId("callback")))),
        )
        worker.handle(Envelope(MessageId("original"), job.message, 1)) *> sent.get
      }
    } yield {
      assertEquals(published.size, 3)
      assertEquals(published.map(expiryOf), List.fill(3)(Some(expiry.toMillis.millis)))
    }
  }

  test("a published error callback carries the job's expiry") {
    val failing: Task[IO, String, String] =
      Task.of(TaskName("failing"), Codecs.text, Codecs.text)(_ => IO.raiseError[String](new IllegalStateException("no")))
    for {
      sent <- Ref.of[IO, List[Message[Array[Byte]]]](Nil)
      results <- MemCache.of[IO, JobId, JobRecord]
      expiry <- IO.realTime.map(_ + 1.hour)
      broker <- Noop.broker[IO]
      published <- broker.consumer(Noop.destination, Noop.settings).use { consumer =>
        val worker = Worker.retrying(consumer, recording(sent), Registry.empty[IO].register(failing), results)
        val job = JobEnvelope(
          id = JobId("failing-expiring"),
          task = failing.name,
          args = Codecs.text.encode("one"),
          options = JobOptions.default.withMaxAttempts(1),
          attempt = 1,
          expiresAt = Some(expiry),
          contentType = failing.contentType,
          onError = List(Step(JobId("on-error"), failing.name, None, failing.contentType)),
        )
        worker.handle(Envelope(MessageId("original"), job.message, 1)).attempt *> sent.get
      }
    } yield {
      assertEquals(published.size, 1)
      assertEquals(published.map(expiryOf), List(Some(expiry.toMillis.millis)))
    }
  }
}
