package kots.jobs.compat

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all._
import io.celery4j.protocol.{ProtocolV2, Task => PeerTask}
import io.celery4j.transport.AmqpBroker
import io.celery4j.worker.Worker
import kots.jobs._
import kots.jobs.protocol.{ResultProtocol, TaskProtocolV2}
import kots.messaging.amqp.{AmqpBroker => OurBroker, AmqpSettings}
import kots.messaging.{Backoff, ConsumerSettings, Destination, Entropy}
import munit.CatsEffectSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.time.{Duration, Instant}
import java.util.UUID
import scala.concurrent.duration._

/** The first round proved the two parsers agree. This one runs the work. */
class WorkerCrossSuite extends CatsEffectSuite {

  override def munitIOTimeout: FiniteDuration = 180.seconds

  private val amqp = AmqpSettings.local("amqp://127.0.0.1:5672")
  private val protocol = new ProtocolV2()
  private val settings = ConsumerSettings.default.withBackoff(Backoff.none)

  private def queue: String = s"cross2-${UUID.randomUUID()}"

  private def peerBroker(name: String): Resource[IO, AmqpBroker] =
    Resource.make(IO.blocking {
      val factory = new com.rabbitmq.client.ConnectionFactory()
      factory.setUri("amqp://127.0.0.1:5672")
      val connection = factory.newConnection()
      val channel = connection.createChannel()
      channel.queueDeclare(name, true, false, false, null)
      (connection, new AmqpBroker(channel))
    })(held => IO.blocking(held._1.close()).attempt.void).map(_._2)

  private def ourBroker: Resource[IO, kots.messaging.Broker[IO, Array[Byte]]] =
    OurBroker.bytes[IO](amqp, Entropy.system[IO])

  private def published(id: String, task: String, args: String): JobEnvelope =
    JobEnvelope(
      JobId(id),
      TaskName(task),
      args.getBytes(UTF_8),
      JobOptions.default,
      1,
      None,
      Set.empty,
      TaskProtocolV2.contentType,
    )

  test("the peer's worker runs a job this project published, and its result reads here") {
    val name = queue
    val id = s"run-${UUID.randomUUID()}"
    val kept = new HeldBackend
    (ourBroker, peerBroker(name)).tupled.use { case (mine, theirs) =>
      for {
        _ <- mine.admin.declare(Destination(name))
        _ <- mine
          .producer(Destination(name))
          .use(_.send(TaskProtocolV2.write(published(id, "proj.compat.add", "[2,3,4]"), "kots@here")))
        ran <- IO.blocking {
          val worker = new Worker(theirs, kept, PeerWorker.registry)
          worker.once(name, Duration.ofSeconds(20))
        }
        _ <- mine.admin.delete(Destination(name)).attempt
      } yield {
        assert(ran.isPresent, "the peer's worker ran nothing")
        assertEquals(ran.get().id(), id)
        assertEquals(ran.get().state().name(), "SUCCESS", "the peer did not report success")
        val stored = kept.written(id).getOrElse(fail("the peer stored nothing"))
        val read = ResultProtocol
          .read(stored, TaskName("proj.compat.add"))
          .getOrElse(fail(s"this project could not read what the peer stored: $stored"))
        assertEquals(read.state, JobState.Success)
        assertEquals(
          read.result.map(new String(_, UTF_8)),
          Some("9"),
          "the peer's answer should be the one the arguments imply",
        )
      }
    }
  }

  test("this project's worker runs a job the peer published, and its result reads there") {
    val name = queue
    val id = s"ours-${UUID.randomUUID()}"
    val adds: Task[IO, List[Long], Long] =
      kots.jobs.json.JsonCodec.task[IO, List[Long], Long](TaskName("proj.compat.add"))(values =>
        IO.pure(values.sum)
      )
    val registry = Registry.empty[IO].register(adds)
    val peerTask = new PeerTask(
      id,
      "proj.compat.add",
      java.util.List.of[Object](java.lang.Long.valueOf(5), java.lang.Long.valueOf(6)),
      java.util.Map.of[String, Object](),
    )
    (ourBroker, peerBroker(name)).tupled.use { case (mine, theirs) =>
      for {
        _ <- mine.admin.declare(Destination(name))
        _ <- IO.blocking(theirs.send(protocol.message(peerTask, name), name))
        taken <- mine
          .consumer(Destination(name), settings)
          .use(consumer => Compat.receiveWithin(consumer, 20.seconds))
        job <- IO.fromOption(taken.flatMap(TaskProtocolV2.read(_).toOption))(
          new AssertionError("this project received nothing from the peer")
        )
        answer <- IO.fromEither(
          adds.args
            .decode(job.args)
            .leftMap(e => new AssertionError(s"could not decode the peer's arguments: $e"))
        ).flatMap(adds.run)
        record = JobRecord.succeeded(job.id, job.task, 1, adds.result.encode(answer))
        stored = ResultProtocol.write(record, Instant.parse("2026-09-20T12:00:00Z"))
        theirRead <- IO.blocking(new io.celery4j.result.JsonResults().decode(stored.getBytes(UTF_8)))
        _ <- mine.admin.delete(Destination(name)).attempt
      } yield {
        assertEquals(answer, 11L, "this project's worker computed the wrong answer")
        assertEquals(theirRead.id(), id)
        assertEquals(theirRead.state().name(), "SUCCESS")
        assert(theirRead.state().successful(), "the peer did not read the result as a success")
      }
    }
  }

  test("a failure the peer's worker raises is read here as a failure") {
    val name = queue
    val id = s"fail-${UUID.randomUUID()}"
    val kept = new HeldBackend
    (ourBroker, peerBroker(name)).tupled.use { case (mine, theirs) =>
      for {
        _ <- mine.admin.declare(Destination(name))
        _ <- mine
          .producer(Destination(name))
          .use(_.send(TaskProtocolV2.write(published(id, "proj.compat.refuses", "[1]"), "kots@here")))
        _ <- IO.blocking(new Worker(theirs, kept, PeerWorker.registry).once(name, Duration.ofSeconds(20)))
        _ <- mine.admin.delete(Destination(name)).attempt
      } yield {
        val stored = kept.written(id).getOrElse(fail("the peer stored nothing for a failed job"))
        val read = ResultProtocol
          .read(stored, TaskName("proj.compat.refuses"))
          .getOrElse(fail(s"this project could not read the peer's failure: $stored"))
        assertEquals(read.state, JobState.Failure, "a failure elsewhere must not read as success")
        assertEquals(
          read.error.map(_.kind),
          Some("java.lang.IllegalStateException"),
          "the error's own type should cross",
        )
      }
    }
  }
}
