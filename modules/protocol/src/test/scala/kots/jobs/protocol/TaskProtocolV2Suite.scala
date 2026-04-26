package kots.jobs.protocol

import io.circe.parser
import kots.jobs._
import kots.messaging.{Codec, Envelope, MessageId}
import munit.FunSuite

import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.duration._

/** The message shape the reference implementation reads and writes. */
class TaskProtocolV2Suite extends FunSuite {

  private def job: JobEnvelope =
    JobEnvelope(JobId("j-1"), TaskName("proj.tasks.add"), Codec.utf8.encode("one"))

  private def received(job: JobEnvelope): Envelope[Array[Byte]] =
    Envelope(MessageId("m-1"), TaskProtocolV2.write(job, "worker@host"), 1, redelivered = false)

  test("the headers are the ones the reference names") {
    val headers = TaskProtocolV2.write(job, "worker@host").headers
    List(
      "lang",
      "task",
      "id",
      "root_id",
      "retries",
      "origin",
      "ignore_result",
      "stamps",
    ).foreach(name => assert(headers.contains(name), s"$name is not a header"))
    List("eta", "expires", "group", "parent_id", "shadow", "timelimit", "stamped_headers")
      .foreach(name =>
        assertEquals(
          headers.get(name),
          None,
          s"$name has nothing to say here, and a transport carrying text would send the word null",
        )
      )
  }

  test("the arguments are not repeated into a header for a monitor to read") {
    val headers = TaskProtocolV2.write(job, "worker@host").headers
    assertEquals(
      headers.get("argsrepr"),
      None,
      "the reference repeats its arguments into a header; this project does not, because that is argument contents",
    )
    assertEquals(headers.get("kwargsrepr"), None)
    assertEquals(headers.get("lang"), Some("py"))
    assertEquals(headers.get("task"), Some("proj.tasks.add"))
    assertEquals(headers.get("id"), Some("j-1"))
    assertEquals(headers.get("root_id"), Some("j-1"))
  }

  test("the body is the three-part sequence the reference reads") {
    val body = new String(TaskProtocolV2.write(job, "worker@host").payload, UTF_8)
    val parsed = parser.parse(body).getOrElse(fail(s"the body is not json: $body"))
    val parts = parsed.asArray.getOrElse(fail("the body is not a sequence"))
    assertEquals(parts.length, 3)
    assertEquals(parts(0).asArray.map(_.length), Some(1))
    assertEquals(parts(0).asArray.flatMap(_.headOption).flatMap(_.asString), Some("one"))
    assert(parts(1).asObject.isDefined, "the keyword arguments are not an object")
    val embedded = parts(2).asObject.getOrElse(fail("the third part is not an object"))
    List("callbacks", "errbacks", "chain", "chord").foreach(name =>
      assert(embedded.contains(name), s"$name is not in the embedded options")
    )
  }

  test("the message says it is json and correlates to the job") {
    val message = TaskProtocolV2.write(job, "worker@host")
    assertEquals(message.properties.contentType, Some("application/json"))
    assertEquals(message.properties.correlationId, Some("j-1"))
  }

  test("a job whose arguments are a list round-trips as that list") {
    val listed = job.copy(args = """[2,3]""".getBytes(UTF_8))
    val read = TaskProtocolV2.read(received(listed))
    assertEquals(read.map(_.id), Right(JobId("j-1")))
    assertEquals(read.map(_.task), Right(TaskName("proj.tasks.add")))
    assertEquals(read.map(j => new String(j.args, UTF_8)), Right("""[2,3]"""))
    assertEquals(read.map(_.attempt), Right(1))
  }

  test("a job whose arguments are not a list crosses as a list of one") {
    val read = TaskProtocolV2.read(received(job))
    assertEquals(
      read.map(j => new String(j.args, UTF_8)),
      Right("""["one"]"""),
      "the foreign format carries a positional list, so a single argument becomes a list of one",
    )
  }

  test("keyword arguments round-trip and an empty mapping is absent") {
    val keyed = job.copy(keywords = Some("""{"debug":true}"""))
    assertEquals(
      TaskProtocolV2.read(received(keyed)).map(_.keywords),
      Right(Some("""{"debug":true}""")),
    )
    assertEquals(TaskProtocolV2.read(received(job)).map(_.keywords), Right(None))
  }

  test("the properties a foreign consumer reads are all set") {
    val properties = TaskProtocolV2.write(job, "worker").properties
    assertEquals(properties.contentType, Some("application/json"))
    assertEquals(properties.correlationId, Some("j-1"))
    assertEquals(properties.replyTo.map(_.name), Some("j-1"))
    assertEquals(properties.priority, Some(0))
    assertEquals(properties.persistent, true)
  }

  test("an attempt is the reference's retry count plus one") {
    val second = job.nextAttempt
    assertEquals(
      TaskProtocolV2.write(second, "worker@host").headers.get("retries"),
      Some("1"),
    )
    assertEquals(TaskProtocolV2.read(received(second)).map(_.attempt), Right(2))
  }

  test("time limits are seconds, hard first, as the reference orders them") {
    val limited = job.copy(options =
      JobOptions.default.withSoftTimeLimit(30.seconds).withHardTimeLimit(60.seconds)
    )
    assertEquals(
      TaskProtocolV2.write(limited, "worker@host").headers.get("timelimit"),
      Some("[60,30]"),
    )
    val read = TaskProtocolV2.read(received(limited))
    assertEquals(read.map(_.options.hardTimeLimit), Right(Some(60.seconds)))
    assertEquals(read.map(_.options.softTimeLimit), Right(Some(30.seconds)))
  }

  test("an expiry round-trips as a moment in time") {
    val expiring = job.copy(expiresAt = Some(1700000000000L.millis))
    val written = TaskProtocolV2.write(expiring, "worker@host").headers.get("expires")
    assertEquals(written, Some("2023-11-14T22:13:20Z"))
    assertEquals(
      TaskProtocolV2.read(received(expiring)).map(_.expiresAt),
      Right(Some(1700000000000L.millis)),
    )
  }

  test("an ignored result is said so and read back") {
    val ignoring = job.copy(options = JobOptions.default.ignoringResult)
    assertEquals(
      TaskProtocolV2.write(ignoring, "worker@host").headers.get("ignore_result"),
      Some("true"),
    )
    assertEquals(
      TaskProtocolV2.read(received(ignoring)).map(_.options.ignoreResult),
      Right(true),
    )
  }

  test("stamps are named and carried the way the reference carries them") {
    val stamped = job.stamped(Stamp("group", "g-1")).stamped(Stamp("batch", "b-2"))
    val headers = TaskProtocolV2.write(stamped, "worker@host").headers
    assertEquals(headers.get("stamped_headers"), Some("""["batch","group"]"""))
    assertEquals(headers.get("stamps"), Some("""{"batch":"b-2","group":"g-1"}"""))
    assertEquals(
      TaskProtocolV2.read(received(stamped)).map(_.stamps),
      Right(Set(Stamp("group", "g-1"), Stamp("batch", "b-2"))),
    )
  }

  private def withHeader(name: String, value: String): Envelope[Array[Byte]] = {
    val bare = TaskProtocolV2.write(job, "worker@host")
    Envelope(MessageId("m"), bare.copy(headers = bare.headers.updated(name, value)), 1, redelivered = false)
  }

  test("a foreign message with a future eta is held until then") {
    val read = TaskProtocolV2.read(withHeader("eta", "2023-11-14T22:13:20+00:00"))
    assertEquals(read.map(_.options.notBefore), Right(Some(1700000000000L.millis)))
    assertEquals(read.map(_.early(1699999999000L.millis)), Right(true))
    assertEquals(read.map(_.early(1700000000000L.millis)), Right(false))
  }

  test("an eta that is absent or null holds nothing back") {
    assertEquals(TaskProtocolV2.read(received(job)).map(_.options.notBefore), Right(None))
    assertEquals(
      TaskProtocolV2.read(withHeader("eta", "null")).map(_.options.notBefore),
      Right(None),
    )
  }

  test("a retry count beyond the bound is a parse failure, not a wrapped attempt") {
    assertEquals(
      TaskProtocolV2.read(withHeader("retries", Int.MaxValue.toString)),
      Left(JobFailure.Malformed("retries")),
    )
    assertEquals(
      TaskProtocolV2.read(withHeader("retries", "-1")),
      Left(JobFailure.Malformed("retries")),
    )
    assertEquals(
      TaskProtocolV2.read(withHeader("retries", "many")),
      Left(JobFailure.Malformed("retries")),
    )
    assertEquals(
      TaskProtocolV2.read(withHeader("retries", (Int.MaxValue - 1).toString)).map(_.attempt),
      Right(Int.MaxValue),
    )
  }

  test("a message with no identity is a parse failure naming the field") {
    val bare = TaskProtocolV2.write(job, "worker@host")
    val without = Envelope(MessageId("m"), bare.copy(headers = bare.headers - "id"), 1, redelivered = false)
    assertEquals(TaskProtocolV2.read(without), Left(JobFailure.Malformed("id")))
  }

  test("a body that is not the reference's shape is refused rather than guessed") {
    val bare = TaskProtocolV2.write(job, "worker@host")
    val broken = Envelope(MessageId("m"), bare.copy(payload = "not json".getBytes(UTF_8)), 1, redelivered = false)
    assertEquals(
      TaskProtocolV2.read(broken).left.map(_.getClass),
      Left(classOf[JobFailure.Undecodable]),
    )
    val wrong = Envelope(MessageId("m"), bare.copy(payload = "{}".getBytes(UTF_8)), 1, redelivered = false)
    assertEquals(
      TaskProtocolV2.read(wrong).left.map(_.getClass),
      Left(classOf[JobFailure.Undecodable]),
    )
  }
}
