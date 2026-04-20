package kots.jobs.compat

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all._
import io.celery4j.protocol.{Message => PeerMessage, ProtocolV2, Task => PeerTask}
import io.celery4j.transport.AmqpBroker
import kots.jobs._
import kots.jobs.protocol.TaskProtocolV2
import kots.messaging.amqp.{AmqpBroker => OurBroker, AmqpSettings}
import kots.messaging.{Backoff, ConsumerSettings, Destination, Entropy}
import munit.CatsEffectSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration
import java.util.UUID
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** A job crosses from this implementation to an independent one, and back.
  * Neither wrote the other's parser, and both read the format from the
  * published document. This is the evidence R-14 asks for. */
class CrossExecutionSuite extends CatsEffectSuite {

  override def munitIOTimeout: FiniteDuration = 120.seconds

  private val amqp = AmqpSettings.local("amqp://127.0.0.1:5672")
  private val protocol = new ProtocolV2()

  private def queue: String = s"compat-${UUID.randomUUID()}"

  /** A channel of the peer's own client, on the same broker. */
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

  test("a job this project publishes is read and run by the independent one") {
    val name = queue
    val id = s"ours-${UUID.randomUUID()}"
    val job = JobEnvelope(
      JobId(id),
      TaskName("proj.compat.add"),
      """[2,3]""".getBytes(UTF_8),
      JobOptions.default,
      1,
      None,
      Set.empty,
      TaskProtocolV2.contentType,
      Nil,
      Nil,
      Nil,
      Map.empty,
      Some("""{"debug":true}"""),
    )
    (ourBroker, peerBroker(name)).tupled.use { case (mine, theirs) =>
      for {
        _ <- mine.admin.declare(Destination(name))
        _ <- mine.producer(Destination(name)).use(_.send(TaskProtocolV2.write(job, "kots@here")))
        read <- IO.blocking(theirs.receive(name, Duration.ofSeconds(20)))
        _ <- IO.blocking(read.ifPresent(m => theirs.done(m)))
        _ <- mine.admin.delete(Destination(name)).attempt
      } yield {
        val message = read.orElseThrow(() => new AssertionError("the peer received nothing"))
        assertEquals(message.task(), "proj.compat.add", "the peer read a different task name")
        assertEquals(message.id(), id, "the peer read a different identity")
        val task = protocol.task(message)
        assertEquals(
          task.args().asScala.toList.map(_.toString),
          List("2", "3"),
          "the peer did not read both positional arguments",
        )
        assertEquals(
          task.kwargs().asScala.toMap.map { case (k, v) => k -> v.toString },
          Map("debug" -> "true"),
          "the peer did not read the keyword arguments",
        )
      }
    }
  }

  test("a job the independent one publishes is read and run by this project") {
    val name = queue
    val id = s"theirs-${UUID.randomUUID()}"
    val peerTask = new PeerTask(
      id,
      "proj.compat.add",
      java.util.List.of[Object](Integer.valueOf(4), Integer.valueOf(5)),
      java.util.Map.of[String, Object]("debug", java.lang.Boolean.TRUE),
    )
    val settings = ConsumerSettings.default.withBackoff(Backoff.none)
    (ourBroker, peerBroker(name)).tupled.use { case (mine, theirs) =>
      for {
        _ <- mine.admin.declare(Destination(name))
        message <- IO.blocking(protocol.message(peerTask, name))
        _ <- IO.blocking(theirs.send(message, name))
        taken <- mine
          .consumer(Destination(name), settings)
          .use(consumer => Compat.receiveWithin(consumer, 20.seconds))
        _ <- mine.admin.delete(Destination(name)).attempt
      } yield {
        val envelope = taken.getOrElse(fail("this project received nothing from the peer"))
        val read = TaskProtocolV2.read(envelope).getOrElse(fail("this project could not read it"))
        assertEquals(read.id, JobId(id), "the identity did not survive")
        assertEquals(read.task, TaskName("proj.compat.add"), "the task name did not survive")
        assertEquals(
          new String(read.args, UTF_8),
          "[4,5]",
          "both positional arguments should survive",
        )
        assertEquals(
          read.keywords,
          Some("""{"debug":true}"""),
          "the keyword arguments should survive",
        )
      }
    }
  }

  test("a job runs here on arguments the independent one chose") {
    val name = queue
    val id = s"run-${UUID.randomUUID()}"
    val peerTask = new PeerTask(
      id,
      "proj.compat.add",
      java.util.List.of[Object](Integer.valueOf(7), Integer.valueOf(8)),
      java.util.Map.of[String, Object](),
    )
    val settings = ConsumerSettings.default.withBackoff(Backoff.none)
    (ourBroker, peerBroker(name)).tupled.use { case (mine, theirs) =>
      for {
        _ <- mine.admin.declare(Destination(name))
        message <- IO.blocking(protocol.message(peerTask, name))
        _ <- IO.blocking(theirs.send(message, name))
        taken <- mine
          .consumer(Destination(name), settings)
          .use(consumer => Compat.receiveWithin(consumer, 20.seconds))
        sum <- IO.fromOption(
          taken
            .flatMap(TaskProtocolV2.read(_).toOption)
            .map(job => Compat.sum(new String(job.args, UTF_8)))
        )(new AssertionError("nothing arrived to run"))
        _ <- mine.admin.delete(Destination(name)).attempt
      } yield assertEquals(sum, 15, "the job did not run on the peer's own arguments")
    }
  }
}
