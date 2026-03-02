package kots.jobs.protocol

import io.circe.{Json, parser}
import kots.jobs._
import munit.FunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant

/** What a stored result keeps of its json type across a read and a write. */
class ResultProtocolSuite extends FunSuite {

  private val task = TaskName("proj.tasks.echo")
  private val at = Instant.parse("2026-09-20T10:00:00Z")

  private def stored(result: Json): String =
    Json
      .obj(
        "task_id" -> Json.fromString("r-1"),
        "status" -> Json.fromString("SUCCESS"),
        "result" -> result,
      )
      .noSpaces

  private def again(result: Json): Json = {
    val record = ResultProtocol.read(stored(result), task).getOrElse(fail("unreadable"))
    parser
      .parse(ResultProtocol.write(record, at))
      .flatMap(_.hcursor.downField("result").as[Json])
      .getOrElse(fail("unwritable"))
  }

  test("a string result that looks like another json type stays a string") {
    List("123", "true", "null", "[1]", "{\"a\":1}").foreach(text =>
      assertEquals(again(Json.fromString(text)), Json.fromString(text), text)
    )
  }

  test("a plain string, a number and a boolean keep their type") {
    List(Json.fromString("hello"), Json.fromInt(15), Json.True, Json.fromDoubleOrNull(1.5))
      .foreach(value => assertEquals(again(value), value))
  }

  test("a plain string is still read as its bare text") {
    val record =
      ResultProtocol.read(stored(Json.fromString("hello")), task).getOrElse(fail("unreadable"))
    assertEquals(record.result.map(new String(_, UTF_8)), Some("hello"))
  }
}
