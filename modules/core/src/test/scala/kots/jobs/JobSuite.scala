package kots.jobs

import cats.effect.IO
import cats.effect.testkit.TestControl
import cats.syntax.all._
import kots.cache.mem.MemCache
import munit.CatsEffectSuite

import scala.concurrent.duration._

final class JobSuite extends CatsEffectSuite {

  private val task: Task[IO, String, String] =
    Task.of(TaskName("echo"), Codecs.text, Codecs.text)(IO.pure)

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

  private def heldUntil[A](
    prefix: String,
    submit: Client[IO] => IO[A],
    receives: Int,
  ): IO[(List[Boolean], List[Boolean])] =
    for {
      broker <- Noop.broker[IO]
      results <- MemCache.of[IO, JobId, JobRecord]
      ids <- JobIds.counting[IO](prefix)
      seen <- (broker.producer(Noop.destination), broker.consumer(Noop.destination, Noop.settings)).tupled.use {
        case (producer, consumer) =>
          val client = Client(producer, Noop.destination, ids, results)
          for {
            _ <- submit(client)
            early <- List.range(0, receives).traverse(_ => consumer.receive)
            _ <- IO.sleep(2.minutes)
            late <- List.range(0, receives).traverse(_ => consumer.receive)
            _ <- late.traverse_(_.traverse_(_.ack))
          } yield (early.map(_.isDefined), late.map(_.isDefined))
      }
    } yield seen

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

  test("a chain given a countdown holds its head until the delay elapses") {
    TestControl
      .executeEmbed(heldUntil("chain-countdown", { client =>
        val head = Signature.of(task).withOptions(JobOptions.default.after(1.minute))
        client.submit(head.andThen(Signature.of(task)), "one")
      }, 1))
      .map(assertEquals(_, (List(false), List(true))))
  }

  test("a group given a countdown holds every member until the delay elapses") {
    TestControl
      .executeEmbed(heldUntil("group-countdown", { client =>
        val member = Signature.of(task).withOptions(JobOptions.default.after(1.minute))
        client.submit(Group.ofAll(Codecs.text, List(member, member)), "one")
      }, 2))
      .map(assertEquals(_, (List(false, false), List(true, true))))
  }
}
