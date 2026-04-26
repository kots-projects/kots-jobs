package kots.jobs.protocol

import kots.jobs._
import kots.messaging.{Envelope, Message, MessageId}
import munit.FunSuite

import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.duration._

/** The older message shape, where the body names the task. */
class TaskProtocolV1Suite extends FunSuite {

  private def received(fields: String): Envelope[Array[Byte]] =
    Envelope(
      MessageId("m-1"),
      Message(
        s"""{"task":"proj.tasks.add","id":"j-1","args":[1,2]$fields}""".getBytes(UTF_8),
        Map.empty,
        None,
      ),
      1, redelivered = false,
    )

  test("a message with an eta is held until then") {
    val read = TaskProtocolV1.read(received(""","eta":"2023-11-14T22:13:20+00:00""""))
    assertEquals(read.map(_.options.notBefore), Right(Some(1700000000000L.millis)))
  }

  test("a message with an expiry is past it afterwards") {
    val read = TaskProtocolV1.read(received(""","expires":"2023-11-14T22:13:20+00:00""""))
    assertEquals(read.map(_.expiresAt), Right(Some(1700000000000L.millis)))
    assertEquals(read.map(_.expired(1700000000001L.millis)), Right(true))
  }

  test("a message with neither runs at once and never expires") {
    val read = TaskProtocolV1.read(received(""","eta":null,"expires":null"""))
    assertEquals(read.map(_.options.notBefore), Right(None))
    assertEquals(read.map(_.expiresAt), Right(None))
  }

  test("a retry count outside the bound is a parse failure") {
    List(Int.MaxValue.toString, "-1", "1.5", "\"many\"").foreach(retries =>
      assertEquals(
        TaskProtocolV1.read(received(s""","retries":$retries""")),
        Left(JobFailure.Malformed("retries")),
        retries,
      )
    )
    assertEquals(
      TaskProtocolV1.read(received(s""","retries":${Int.MaxValue - 1}""")).map(_.attempt),
      Right(Int.MaxValue),
    )
    assertEquals(TaskProtocolV1.read(received(""","retries":null""")).map(_.attempt), Right(1))
  }
}
