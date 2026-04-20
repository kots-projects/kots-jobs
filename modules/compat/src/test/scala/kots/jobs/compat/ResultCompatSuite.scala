package kots.jobs.compat

import io.celery4j.result.{JsonResults, TaskResult}
import kots.jobs._
import kots.jobs.protocol.ResultProtocol
import munit.FunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import scala.jdk.CollectionConverters._

/** A result this project stores, read by the independent implementation's
  * own parser, and one of its results read here. */
class ResultCompatSuite extends FunSuite {

  private val results = new JsonResults()
  private val at = Instant.parse("2026-09-20T10:00:00Z")
  private val task = TaskName("proj.compat.add")

  test("a successful result this project stores is read by the peer") {
    val record = JobRecord.succeeded(JobId("r-1"), task, 1, "9".getBytes(UTF_8))
    val written = ResultProtocol.write(record, at)
    val read = results.decode(written.getBytes(UTF_8))
    assertEquals(read.id(), "r-1")
    assertEquals(read.state().name(), "SUCCESS")
    assert(read.state().successful(), "the peer did not read it as successful")
    assert(read.state().terminal(), "the peer did not read it as finished")
  }

  test("a failed result this project stores is read by the peer as failed") {
    val record =
      JobRecord.failed(JobId("r-2"), task, 2, JobError("java.lang.IllegalStateException", "no"))
    val read = results.decode(ResultProtocol.write(record, at).getBytes(UTF_8))
    assertEquals(read.id(), "r-2")
    assertEquals(read.state().name(), "FAILURE")
    assert(read.state().failed(), "the peer did not read it as failed")
  }

  test("every state this project has is a state the peer reads") {
    JobState.all.foreach { state =>
      val record = JobRecord(JobId("r-3"), task, state, 1, None, None)
      val read = results.decode(ResultProtocol.write(record, at).getBytes(UTF_8))
      assertEquals(
        read.state().name(),
        ResultProtocol.name(state),
        s"the peer read ${state.name} differently",
      )
    }
  }

  test("a result the peer writes is read back here with its value") {
    val theirs = new TaskResult(
      Map[String, Object](
        "task_id" -> "r-4",
        "status" -> "SUCCESS",
        "result" -> Integer.valueOf(15),
        "traceback" -> null,
        "children" -> java.util.List.of(),
        "date_done" -> "2026-09-20T10:00:00+00:00",
      ).asJava
    )
    val written = new String(results.encode(theirs), UTF_8)
    val read = ResultProtocol.read(written, task).getOrElse(fail(s"could not read: $written"))
    assertEquals(read.id, JobId("r-4"))
    assertEquals(read.state, JobState.Success)
    assertEquals(read.result.map(new String(_, UTF_8)), Some("15"))
  }

  test("a failure the peer writes is read back here as a failure") {
    val theirs = new TaskResult(
      Map[String, Object](
        "task_id" -> "r-5",
        "status" -> "FAILURE",
        "result" -> Map[String, Object](
          "exc_type" -> "ValueError",
          "exc_message" -> java.util.List.of("bad input"),
        ).asJava,
        "traceback" -> "Traceback (most recent call last)",
        "children" -> java.util.List.of(),
        "date_done" -> "2026-09-20T10:00:00+00:00",
      ).asJava
    )
    val written = new String(results.encode(theirs), UTF_8)
    val read = ResultProtocol.read(written, task).getOrElse(fail(s"could not read: $written"))
    assertEquals(read.state, JobState.Failure)
    assertEquals(read.error.map(_.kind), Some("ValueError"))
    assertEquals(read.error.map(_.description), Some("bad input"))
    assert(read.error.flatMap(_.trace).isDefined, "the peer's traceback was dropped")
  }

  test("the key a foreign consumer looks under is the one this project writes") {
    assertEquals(ResultProtocol.key(JobId("r-6")), "celery-task-meta-r-6")
    assertEquals(ResultProtocol.prefix, io.celery4j.result.RedisBackend.PREFIX)
  }

  test("a status neither side knows is a parse failure, not a pending job") {
    val invented = """{"task_id":"r-7","status":"INVENTED","result":null}"""
    assert(ResultProtocol.read(invented, task).isLeft, "an unknown status was accepted")
    assert(ResultProtocol.read("not json", task).isLeft)
    assert(ResultProtocol.read("""{"status":"SUCCESS"}""", task).isLeft, "no identity was accepted")
  }
}
