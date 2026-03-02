package kots.jobs.protocol

import io.circe.{Json, parser}
import kots.jobs._

import java.nio.charset.StandardCharsets.UTF_8
import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneOffset}

/** The result record as the reference implementation stores it, so a store
  * shared with a foreign consumer is read by both. */
object ResultProtocol {

  /** The key a foreign consumer looks under. */
  val prefix: String = "celery-task-meta-"

  def key(id: JobId): String = s"$prefix${id.value}"

  private val iso = DateTimeFormatter.ISO_INSTANT.withZone(ZoneOffset.UTC)

  /** The names the reference gives the states, which are not this project's. */
  private val outward: Map[JobState, String] =
    Map(
      JobState.Pending -> "PENDING",
      JobState.Received -> "RECEIVED",
      JobState.Started -> "STARTED",
      JobState.Success -> "SUCCESS",
      JobState.Failure -> "FAILURE",
      JobState.Retry -> "RETRY",
      JobState.Revoked -> "REVOKED",
      JobState.Rejected -> "REJECTED",
      JobState.Ignored -> "IGNORED",
    )

  private val inward: Map[String, JobState] = outward.map(_.swap)

  def name(state: JobState): String = outward.getOrElse(state, "PENDING")

  def state(name: String): Option[JobState] = inward.get(name)

  /** Writes a record in the shape a foreign consumer reads. An error's type
    * is split the way the format splits it: the name alone under exc_type
    * and what it belongs to under exc_module. */
  def write(record: JobRecord, at: Instant): String = {
    val value = record.result
      .map(bytes => new String(bytes, UTF_8))
      .flatMap(text => parser.parse(text).toOption.orElse(Some(Json.fromString(text))))
      .getOrElse(Json.Null)
    val failure = record.error.map { held =>
      val dot = held.kind.lastIndexOf('.')
      val simple = if (dot > 0) held.kind.substring(dot + 1) else held.kind
      val module = if (dot > 0) Json.fromString(held.kind.substring(0, dot)) else Json.Null
      Json.obj(
        "exc_type" -> Json.fromString(simple),
        "exc_message" -> Json.arr(Json.fromString(held.description)),
        "exc_module" -> module,
      )
    }
    Json
      .obj(
        "task_id" -> Json.fromString(record.id.value),
        "status" -> Json.fromString(name(record.state)),
        "result" -> failure.getOrElse(value),
        "traceback" -> record.error.flatMap(_.trace).fold(Json.Null)(Json.fromString),
        "children" -> Json.arr(),
        "date_done" -> Json.fromString(iso.format(at)),
      )
      .noSpaces
  }

  /** A string stays bare unless its text would read back as another type. */
  private def bare(value: Json): String =
    value.asString.filter(parser.parse(_).isLeft).getOrElse(value.noSpaces)

  /** Reads a record a foreign producer stored. A state neither side knows is
    * a parse failure, never a silent pending. */
  def read(text: String, task: TaskName): Either[JobFailure, JobRecord] =
    for {
      json <- parser.parse(text).left.map(_ => JobFailure.Undecodable(task))
      cursor = json.hcursor
      id <- cursor.get[String]("task_id").left.map(_ => JobFailure.Malformed("task_id"))
      status <- cursor.get[String]("status").left.map(_ => JobFailure.Malformed("status"))
      held <- state(status).toRight(JobFailure.Malformed(s"status: $status"))
    } yield {
      val value = cursor.downField("result").focus.filterNot(_.isNull)
      val error =
        value
          .flatMap(_.asObject)
          .flatMap(o => o("exc_type").flatMap(_.asString).map(kind => (kind, o)))
          .map { case (kind, o) =>
            val message = o("exc_message")
              .flatMap(_.asArray)
              .flatMap(_.headOption)
              .flatMap(_.asString)
              .getOrElse("")
            val module = o("exc_module").flatMap(_.asString).filter(_.nonEmpty)
            val full = module.fold(kind)(held => s"$held.$kind")
            JobError(full, message, cursor.get[String]("traceback").toOption)
          }
      JobRecord(
        JobId(id),
        task,
        held,
        1,
        if (error.isDefined) None
        else value.map(v => bare(v).getBytes(UTF_8)),
        error,
      )
    }
}
