package kots.jobs.protocol

import io.circe.{Json, parser}
import kots.jobs._
import kots.messaging.{Envelope, Message, MessageId, MessageProperties}
import munit.FunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64
import scala.io.Source

/** A message the reference implementation itself wrote, parsed here. The
  * fixture is never edited to make a case pass. */
class CapturedMessageSuite extends FunSuite {

  private def fixture(name: String): Json = {
    val stream = getClass.getResourceAsStream(s"/protocol/$name")
    assert(stream != null, s"$name is not on the test path")
    val text = Source.fromInputStream(stream, "UTF-8").mkString
    parser.parse(text).getOrElse(fail(s"$name is not json"))
  }

  /** The fixture is a broker envelope: headers as typed json, body base64.
    * A message on the wire carries the decoded body and its headers as the
    * text a transport renders them to. */
  private def received(name: String): Envelope[Array[Byte]] = {
    val held = fixture(name)
    val cursor = held.hcursor
    val body = cursor.get[String]("body").getOrElse(fail("no body"))
    val headers = cursor
      .downField("headers")
      .as[Map[String, Json]]
      .getOrElse(fail("no headers"))
      .map { case (name, value) => name -> value.asString.getOrElse(value.noSpaces) }
    val properties = cursor.downField("properties")
    Envelope(
      MessageId("captured"),
      Message(
        Base64.getDecoder.decode(body),
        headers,
        None,
        MessageProperties.default
          .withContentType(cursor.get[String]("content-type").getOrElse("application/json"))
          .withCorrelationId(properties.get[String]("correlation_id").getOrElse("")),
      ),
      1,
      redelivered = false,
    )
  }

  test("a captured message parses, with its identity and task name") {
    val read = TaskProtocolV2.read(received("v2-captured-example.json"))
    assertEquals(read.map(_.id), Right(JobId("6a805cc4-778a-4527-88ec-101cf8a8f6ae")))
    assertEquals(read.map(_.task), Right(TaskName("proj.java.echo")))
    assertEquals(read.map(_.attempt), Right(1))
  }

  test("a captured message's positional arguments all survive") {
    val read = TaskProtocolV2.read(received("v2-captured-example.json"))
    val args = read.map(job => new String(job.args, UTF_8)).getOrElse(fail("no args"))
    val parsed = parser.parse(args).getOrElse(fail(s"the arguments are not json: $args"))
    assertEquals(
      parsed.asArray.map(_.flatMap(_.asNumber).flatMap(_.toInt).toList),
      Some(List(2, 3)),
      s"both positional arguments should survive, got: $args",
    )
  }

  test("a captured message's keyword arguments survive") {
    val read = TaskProtocolV2.read(received("v2-captured-example.json"))
    val keywords = read.map(_.keywords).getOrElse(fail("no keywords"))
    assertEquals(keywords, Some("""{"debug":true}"""))
  }

  test("a captured message's null-valued headers are read as absent") {
    val read = TaskProtocolV2.read(received("v2-captured-example.json"))
    assertEquals(read.map(_.expiresAt), Right(None))
    assertEquals(read.map(_.options.softTimeLimit), Right(None))
    assertEquals(read.map(_.options.hardTimeLimit), Right(None))
    assertEquals(read.map(_.stamps), Right(Set.empty[Stamp]))
    assertEquals(read.map(_.options.ignoreResult), Right(false))
  }

  test("a captured message's unknown headers are carried, not dropped") {
    val read = TaskProtocolV2.read(received("v2-captured-example.json"))
    val carried = read.map(_.headers).getOrElse(Map.empty)
    assertEquals(carried.get("origin"), Some("gen10@8586b176017f"))
    assertEquals(carried.get("argsrepr"), Some("[2, 3]"))
    assertEquals(carried.get("replaced_task_nesting"), Some("0"))
  }

  test("the documented example parses the same way") {
    val read = TaskProtocolV2.read(received("v2-documented-example.json"))
    assertEquals(read.map(_.task), Right(TaskName("proj.tasks.add")))
    val args = read.map(job => new String(job.args, UTF_8)).getOrElse(fail("no args"))
    assertEquals(
      parser.parse(args).toOption.flatMap(_.asArray).map(_.length),
      Some(2),
      s"the documented example has two arguments, got: $args",
    )
  }
}
