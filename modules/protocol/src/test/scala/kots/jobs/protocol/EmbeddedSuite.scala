package kots.jobs.protocol

import io.circe.Json
import kots.jobs._
import munit.FunSuite

import java.nio.charset.StandardCharsets.UTF_8

/** The signatures a message embeds, as written and as read. */
class EmbeddedSuite extends FunSuite {

  test("a step round-trips its keywords") {
    val step = Step(
      JobId("s-1"),
      TaskName("proj.tasks.add"),
      Some("[1]".getBytes(UTF_8)),
      TaskProtocolV2.contentType,
      Some("""{"scale":2}"""),
    )
    val written = Embedded.signature(step)
    assertEquals(written.hcursor.downField("kwargs").focus, Some(Json.obj("scale" -> Json.fromInt(2))))
    val read = Embedded.steps(Some(Json.arr(written)), JobId("p"), reversed = false)
    assertEquals(read.map(_.keywords), List(Some("""{"scale":2}""")))
  }

  test("a step with no keywords writes none and reads none") {
    val step = Step(JobId("s-2"), TaskName("proj.tasks.add"), None, TaskProtocolV2.contentType)
    val written = Embedded.signature(step)
    assertEquals(written.hcursor.downField("kwargs").focus, Some(Json.obj()))
    assertEquals(
      Embedded.steps(Some(Json.arr(written)), JobId("p"), reversed = false).map(_.keywords),
      List(None),
    )
  }
}
