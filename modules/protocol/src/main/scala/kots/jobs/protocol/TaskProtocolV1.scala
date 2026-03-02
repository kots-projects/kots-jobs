package kots.jobs.protocol

import io.circe.{Json, parser}
import kots.jobs._
import kots.messaging.Envelope

import java.nio.charset.StandardCharsets.UTF_8

/** The older version of the same format, where the task is named in the body
  * rather than in the headers. Producers of it still exist, so it is read;
  * nothing here writes it. */
object TaskProtocolV1 {

  /** Reads a message of the older version. */
  def read(envelope: Envelope[Array[Byte]]): Either[JobFailure, JobEnvelope] =
    for {
      body <- parser
        .parse(new String(envelope.message.payload, UTF_8))
        .left
        .map(_ => JobFailure.Undecodable(TaskName("unknown")))
      cursor = body.hcursor
      held = cursor.downField("retries").focus.filterNot(_.isNull)
      retries <- held.fold[Either[JobFailure, Int]](Right(0))(_.as[Int].left.map(_ => JobFailure.Malformed("retries")))
      attempt <- TaskProtocolV2.attemptAfter(retries)
      task <- cursor.get[String]("task").left.map(_ => JobFailure.Malformed("task"))
      id <- cursor.get[String]("id").left.map(_ => JobFailure.Malformed("id"))
    } yield {
      val args = cursor.downField("args").focus.filter(_.isArray).getOrElse(Json.arr())
      val keywords = cursor
        .downField("kwargs")
        .focus
        .flatMap(_.asObject)
        .map(Json.fromJsonObject(_).noSpaces)
        .filter(_ != "{}")
      val moment = (name: String) =>
        cursor.get[String](name).toOption.flatMap(TaskProtocolV2.instant)
      JobEnvelope(
        JobId(id),
        TaskName(task),
        args.noSpaces.getBytes(UTF_8),
        JobOptions.default.copy(notBefore = moment("eta")),
        attempt,
        moment("expires"),
        Set.empty,
        TaskProtocolV2.contentType,
        Nil,
        Nil,
        Nil,
        Map.empty,
        keywords,
      )
    }
}

/** Which version of the format a message is, decided the way the format
  * itself decides it: the newer names its task in the headers, the older in
  * the body. */
object Protocols {

  sealed trait Version { def number: Int }
  case object One extends Version { val number = 1 }
  case object Two extends Version { val number = 2 }

  /** The version a message is written in. */
  def of(envelope: Envelope[Array[Byte]]): Version =
    if (envelope.message.headers.get("task").exists(_.nonEmpty)) Two else One

  /** Reads a message of either version. */
  def read(envelope: Envelope[Array[Byte]]): Either[JobFailure, JobEnvelope] =
    of(envelope) match {
      case Two => TaskProtocolV2.read(envelope)
      case One => TaskProtocolV1.read(envelope)
    }
}
