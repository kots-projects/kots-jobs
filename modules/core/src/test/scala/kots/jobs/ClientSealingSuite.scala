package kots.jobs

import cats.effect.IO
import cats.syntax.all._
import kots.cache.mem.MemCache
import munit.CatsEffectSuite

final class ClientSealingSuite extends CatsEffectSuite {

  private val task: Task[IO, String, String] =
    Task.of(TaskName("echo"), Codecs.text, Codecs.text)(IO.pure)

  test("the head of a chain carries the seal the client was given") {
    (for {
      broker <- Noop.broker[IO]
      _ <- broker.admin.declare(Noop.destination)
      results <- MemCache.of[IO, JobId, JobRecord]
      ids <- JobIds.counting[IO]("sealed")
      signer = new Signer[IO] {
        def seal(envelope: JobEnvelope): IO[JobEnvelope] =
          IO.pure(envelope.sealedWith("marker"))
        def verify(envelope: JobEnvelope): IO[JobEnvelope] = IO.pure(envelope)
      }
      carried <- (broker.producer(Noop.destination), broker.consumer(Noop.destination, Noop.settings)).tupled.use {
        case (producer, consumer) =>
          val client = Client(producer, Noop.destination, ids, results).sealing(signer)
          val chain = Signature.of(task).andThen(Signature.of(task))
          for {
            _ <- client.submit(chain, "one")
            received <- consumer.receive
          } yield received.flatMap(_.envelope.message.headers.get(JobEnvelope.sealHeader))
      }
    } yield assertEquals(carried, Some("marker")))
  }

  test("every member of a group carries the seal the client was given") {
    (for {
      broker <- Noop.broker[IO]
      _ <- broker.admin.declare(Noop.destination)
      results <- MemCache.of[IO, JobId, JobRecord]
      ids <- JobIds.counting[IO]("sealed")
      signer = new Signer[IO] {
        def seal(envelope: JobEnvelope): IO[JobEnvelope] =
          IO.pure(envelope.sealedWith("marker"))
        def verify(envelope: JobEnvelope): IO[JobEnvelope] = IO.pure(envelope)
      }
      carried <- (broker.producer(Noop.destination), broker.consumer(Noop.destination, Noop.settings)).tupled.use {
        case (producer, consumer) =>
          val client = Client(producer, Noop.destination, ids, results).sealing(signer)
          val group = Group.of(task, List("a", "b"))
          for {
            _ <- client.submit(group, "one")
            first <- consumer.receive
            second <- consumer.receive
          } yield List(first, second).map(_.flatMap(_.envelope.message.headers.get(JobEnvelope.sealHeader)))
      }
    } yield assertEquals(carried, List(Some("marker"), Some("marker"))))
  }
}
