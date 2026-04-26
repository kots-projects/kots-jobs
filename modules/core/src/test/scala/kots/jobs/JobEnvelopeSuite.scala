package kots.jobs

import kots.messaging.{Envelope, Message, MessageId}
import munit.FunSuite

class JobEnvelopeSuite extends FunSuite {

  private def received(message: Message[Array[Byte]]): Envelope[Array[Byte]] =
    Envelope(MessageId("m-1"), message, 1, redelivered = false)

  test("a job read back carries the identity it was published with") {
    val job = JobEnvelope(JobId("j-1"), TaskName("echo"), Codecs.text.encode("one"))
    val read = JobEnvelope.read(received(job.message))
    assertEquals(read.map(_.id), Right(JobId("j-1")))
    assertEquals(read.map(_.task), Right(TaskName("echo")))
    assertEquals(read.map(j => Codecs.text.decode(j.args)), Right(Right("one")))
  }

  test("an absent identity is a parse failure naming the field") {
    val message = Message.of(Codecs.text.encode("one"))
    assertEquals(
      JobEnvelope.read(received(message)),
      Left(JobFailure.Malformed(JobEnvelope.idHeader)),
    )
  }

  test("an empty identity is refused as absent") {
    val message = Message(
      Codecs.text.encode("one"),
      Map(JobEnvelope.idHeader -> "", JobEnvelope.taskHeader -> "echo"),
      None,
    )
    assertEquals(
      JobEnvelope.read(received(message)),
      Left(JobFailure.Malformed(JobEnvelope.idHeader)),
    )
  }

  test("an absent task name is a parse failure naming the field") {
    val message =
      Message(Codecs.text.encode("one"), Map(JobEnvelope.idHeader -> "j-1"), None)
    assertEquals(
      JobEnvelope.read(received(message)),
      Left(JobFailure.Malformed(JobEnvelope.taskHeader)),
    )
  }
}
