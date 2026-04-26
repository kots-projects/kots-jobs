package kots.jobs.compat

import io.celery4j.protocol.{ProtocolV2, Task => PeerTask, TaskBody}
import kots.jobs._
import kots.jobs.protocol.TaskProtocolV2
import kots.messaging.{Envelope, MessageId}
import munit.FunSuite

import java.nio.charset.StandardCharsets.UTF_8
import scala.jdk.CollectionConverters._

/** What a message carries besides its arguments: the work that follows it. */
class EmbeddedCompatSuite extends FunSuite {

  private val protocol = new ProtocolV2()
  private val task = TaskName("proj.compat.add")

  private def received(job: JobEnvelope): Envelope[Array[Byte]] =
    Envelope(MessageId("m"), TaskProtocolV2.write(job, "kots@here"), 1, redelivered = false)

  private def step(name: String, id: String): Step =
    Step(JobId(id), TaskName(name), Some("""[1]""".getBytes(UTF_8)), TaskProtocolV2.contentType)

  test("a continuation this project writes is read by the peer as a chain") {
    val job = JobEnvelope(
      JobId("c-1"),
      task,
      """[2,3]""".getBytes(UTF_8),
      JobOptions.default,
      1,
      None,
      Set.empty,
      TaskProtocolV2.contentType,
      List(step("proj.compat.double", "c-2")),
    )
    val message = TaskProtocolV2.write(job, "kots@here")
    val body = protocol.body(Peer.asPeerMessage(message))
    val chain = body.embedded(TaskBody.CHAIN)
    assert(chain.isPresent, "the peer sees no chain where this project wrote a continuation")
  }

  test("a callback this project writes is read by the peer") {
    val job = JobEnvelope(
      JobId("c-3"),
      task,
      """[2,3]""".getBytes(UTF_8),
      JobOptions.default,
      1,
      None,
      Set.empty,
      TaskProtocolV2.contentType,
      Nil,
      List(step("proj.compat.notify", "c-4")),
      List(step("proj.compat.alert", "c-5")),
    )
    val message = TaskProtocolV2.write(job, "kots@here")
    val json = io.circe.parser
      .parse(new String(message.payload, UTF_8))
      .getOrElse(fail("the body is not json"))
    val embedded = json.asArray.flatMap(_.lift(2)).flatMap(_.asObject).getOrElse(fail("no embed"))
    assert(
      embedded("callbacks").exists(!_.isNull),
      "a success callback should cross the boundary",
    )
    assert(embedded("errbacks").exists(!_.isNull), "an error callback should cross the boundary")
  }

  test("a chain the peer writes is read here as a continuation") {
    val next = Map[String, Object](
      "task" -> "proj.compat.double",
      "args" -> java.util.List.of[Object](Integer.valueOf(5)),
      "kwargs" -> java.util.Map.of[String, Object](),
      "options" -> java.util.Map.of[String, Object](),
    ).asJava
    val peerTask = new PeerTask(
      "p-1",
      "proj.compat.add",
      java.util.List.of[Object](Integer.valueOf(2), Integer.valueOf(3)),
      java.util.Map.of[String, Object](),
    )
    val body = new TaskBody(
      peerTask.args(),
      peerTask.kwargs(),
      java.util.Map.of[String, Object](TaskBody.CHAIN, java.util.List.of[Object](next)),
    )
    val message = protocol.message(peerTask, body, "compat")
    val envelope = Peer.asEnvelope(message)
    val read = TaskProtocolV2.read(envelope).getOrElse(fail("this project could not read it"))
    assertEquals(
      read.continuation.map(_.task.value),
      List("proj.compat.double"),
      "a chain the peer sent should arrive as a continuation, not be dropped",
    )
  }

  test("a group callback neither side carries is visible, not silently ignored") {
    val next = Map[String, Object](
      "task" -> "proj.compat.total",
      "args" -> java.util.List.of[Object](),
      "kwargs" -> java.util.Map.of[String, Object](),
      "options" -> java.util.Map.of[String, Object](),
    ).asJava
    val peerTask = new PeerTask(
      "g-1",
      "proj.compat.add",
      java.util.List.of[Object](Integer.valueOf(1)),
      java.util.Map.of[String, Object](),
    )
    val body = new TaskBody(
      peerTask.args(),
      peerTask.kwargs(),
      java.util.Map.of[String, Object](TaskBody.CHORD, next),
    )
    val read = TaskProtocolV2
      .read(Peer.asEnvelope(protocol.message(peerTask, body, "compat")))
      .getOrElse(fail("a message naming a group callback was not read"))
    assert(
      read.headers.contains("chord"),
      "a group callback should be visible in the headers, not dropped in silence",
    )
    assertEquals(read.chord, None, "this project does not honour a foreign group barrier")
  }

  test("this project writes no group callback, because nothing reads one") {
    val job = JobEnvelope(JobId("g-2"), task, """[1]""".getBytes(UTF_8))
    val json = io.circe.parser
      .parse(new String(TaskProtocolV2.write(job, "kots").payload, UTF_8))
      .getOrElse(fail("the body is not json"))
    val embedded = json.asArray.flatMap(_.lift(2)).flatMap(_.asObject).getOrElse(fail("no embed"))
    assert(embedded("chord").exists(_.isNull), "a group callback was written that nothing reads")
  }
}
