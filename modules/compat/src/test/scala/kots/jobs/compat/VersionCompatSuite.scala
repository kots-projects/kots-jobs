package kots.jobs.compat

import io.celery4j.protocol.{ProtocolV1, ProtocolV2, Task => PeerTask}
import kots.jobs._
import kots.jobs.protocol.{Protocols, TaskProtocolV2}
import munit.FunSuite

import java.nio.charset.StandardCharsets.UTF_8

/** Each version of the format is recognised as the version it is. */
class VersionCompatSuite extends FunSuite {

  private val newer = new ProtocolV2()
  private val older = new ProtocolV1()

  private def peerTask(id: String) =
    new PeerTask(
      id,
      "proj.compat.add",
      java.util.List.of[Object](Integer.valueOf(2), Integer.valueOf(3)),
      java.util.Map.of[String, Object]("debug", java.lang.Boolean.TRUE),
    )

  test("a message of the older version is recognised as the older version") {
    val envelope = Peer.asEnvelope(older.message(peerTask("v1-1"), "compat"))
    assertEquals(Protocols.of(envelope), Protocols.One: Protocols.Version)
  }

  test("a message of the newer version is recognised as the newer version") {
    val envelope = Peer.asEnvelope(newer.message(peerTask("v2-1"), "compat"))
    assertEquals(Protocols.of(envelope), Protocols.Two: Protocols.Version)
  }

  test("a message of the older version is read, not misread as the newer") {
    val envelope = Peer.asEnvelope(older.message(peerTask("v1-2"), "compat"))
    val read = Protocols.read(envelope).getOrElse(fail("the older version was not read"))
    assertEquals(read.id, JobId("v1-2"))
    assertEquals(read.task, TaskName("proj.compat.add"))
    assertEquals(new String(read.args, UTF_8), "[2,3]")
    assertEquals(read.keywords, Some("""{"debug":true}"""))
  }

  test("the newer reader alone refuses an older message rather than inventing one") {
    val envelope = Peer.asEnvelope(older.message(peerTask("v1-3"), "compat"))
    assertEquals(
      TaskProtocolV2.read(envelope).left.map(_.getClass),
      Left(classOf[JobFailure.Malformed]),
      "the newer reader should refuse an older message",
    )
  }

  test("both versions carry the same work to the same place") {
    val one = Protocols.read(Peer.asEnvelope(older.message(peerTask("same-1"), "compat")))
    val two = Protocols.read(Peer.asEnvelope(newer.message(peerTask("same-2"), "compat")))
    assertEquals(one.map(_.task), two.map(_.task))
    assertEquals(one.map(j => new String(j.args, UTF_8)), two.map(j => new String(j.args, UTF_8)))
    assertEquals(one.map(_.keywords), two.map(_.keywords))
  }
}
