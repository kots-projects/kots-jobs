package kots.jobs.compat

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all._
import io.celery4j.transport.AmqpBroker
import io.celery4j.worker.Worker
import kots.jobs._
import kots.jobs.protocol.{ResultProtocol, TaskProtocolV2}
import kots.messaging.amqp.{AmqpBroker => OurBroker, AmqpSettings}
import kots.messaging.{Destination, Entropy}
import munit.CatsEffectSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration
import java.util.UUID
import scala.concurrent.duration._

/** A chain that begins in one implementation and ends in the other. */
class ChainCrossSuite extends CatsEffectSuite {

  override def munitIOTimeout: FiniteDuration = 180.seconds

  private val amqp = AmqpSettings.local("amqp://127.0.0.1:5672")

  private def peerBroker(name: String): Resource[IO, AmqpBroker] =
    Resource.make(IO.blocking {
      val factory = new com.rabbitmq.client.ConnectionFactory()
      factory.setUri("amqp://127.0.0.1:5672")
      val connection = factory.newConnection()
      val channel = connection.createChannel()
      channel.queueDeclare(name, true, false, false, null)
      (connection, new AmqpBroker(channel))
    })(held => IO.blocking(held._1.close()).attempt.void).map(_._2)

  test("a chain begun here is carried on by the peer, and the second step sees the first") {
    val name = s"chain2-${UUID.randomUUID()}"
    val first = s"step1-${UUID.randomUUID()}"
    val second = s"step2-${UUID.randomUUID()}"
    val kept = new HeldBackend
    val job = JobEnvelope(
      JobId(first),
      TaskName("proj.compat.add"),
      """[2,3]""".getBytes(UTF_8),
      JobOptions.default,
      1,
      None,
      Set.empty,
      TaskProtocolV2.contentType,
      List(Step(JobId(second), TaskName("proj.compat.double"), None, TaskProtocolV2.contentType)),
    )
    (OurBroker.bytes[IO](amqp, Entropy.system[IO]), peerBroker(name)).tupled.use {
      case (mine, theirs) =>
        for {
          _ <- mine.admin.declare(Destination(name))
          _ <- mine.producer(Destination(name)).use(_.send(TaskProtocolV2.write(job, "kots@here")))
          ran <- IO.blocking {
            val worker = new Worker(theirs, kept, PeerWorker.registry)
            worker.some(name, Duration.ofSeconds(20), 2)
          }
          _ <- mine.admin.delete(Destination(name)).attempt
        } yield {
          assertEquals(ran.size(), 2, "the peer should have run both steps of the chain")
          val step = kept
            .written(second)
            .getOrElse(fail("the peer never ran the step this project named next"))
          val read = ResultProtocol
            .read(step, TaskName("proj.compat.double"))
            .getOrElse(fail(s"this project could not read the second step: $step"))
          assertEquals(read.state, JobState.Success)
          assertEquals(
            read.result.map(new String(_, UTF_8)),
            Some("10"),
            "the second step should have doubled what the first produced",
          )
        }
    }
  }

  test("the options a message carries reach the peer, as the text a transport carries") {
    val id = s"opts-${UUID.randomUUID()}"
    val job = JobEnvelope(
      JobId(id),
      TaskName("proj.compat.add"),
      """[1]""".getBytes(UTF_8),
      JobOptions.default.withMaxAttempts(5),
      3,
      Some(1800000000000L.millis),
      Set.empty,
      TaskProtocolV2.contentType,
    )
    val message = Peer.asPeerMessage(TaskProtocolV2.write(job, "kots@here"))
    assertEquals(message.id(), id, "the identity did not survive")
    assertEquals(message.task(), "proj.compat.add")
    assertEquals(
      message.headers().text("retries").orElse(null),
      "2",
      "an attempt of three is two retries to the other side",
    )
    assertEquals(
      message.headers().text("expires").isPresent,
      true,
      "an expiry should reach the other side",
    )
  }

  test("a number this format wants as a number arrives as text, which is the limit") {
    val job = JobEnvelope(JobId("n-1"), TaskName("proj.compat.add"), """[1]""".getBytes(UTF_8))
    val message = Peer.asPeerMessage(TaskProtocolV2.write(job, "kots"))
    val refused = scala.util.Try(message.headers().number("retries", -1L)).failed.toOption
    assert(
      refused.exists(_.getMessage.contains("is not a number")),
      "a reader asking for retries as a number should be refused, which is what the transport's text-only headers cost (MQ-82)",
    )
    assertEquals(
      message.headers().text("retries").orElse(null),
      "0",
      "the value is there, as text",
    )
  }

  test("a message with no options names none of them rather than naming nulls") {
    val job = JobEnvelope(JobId("bare"), TaskName("proj.compat.add"), """[1]""".getBytes(UTF_8))
    val headers = TaskProtocolV2.write(job, "kots@here").headers
    List("eta", "expires", "group", "parent_id", "shadow", "timelimit").foreach(name =>
      assertEquals(
        headers.get(name),
        None,
        s"$name should be absent, not the word null, when there is nothing to say",
      )
    )
    assertEquals(headers.get("task"), Some("proj.compat.add"))
    assertEquals(headers.get("retries"), Some("0"))
  }
}
