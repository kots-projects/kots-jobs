package kots.jobs

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64

/** What a worker does once a job has produced its result. */
object Continuation {

  private val encoder = Base64.getEncoder
  private val decoder = Base64.getDecoder

  /** Writes the steps still to run as one header value. */
  def write(steps: List[Step]): String = steps.map(one).mkString(";")

  /** Reads the steps still to run; unreadable text carries no steps. */
  def read(text: String): List[Step] =
    if (text.isEmpty) Nil else text.split(";", -1).toList.flatMap(step)

  private def one(step: Step): String =
    List(
      encode(step.id.value),
      encode(step.task.value),
      step.args.fold("")(encoder.encodeToString),
      encode(step.contentType.value),
      step.keywords.fold("")(encode),
    ).mkString(":")

  private def step(text: String): Option[Step] =
    text.split(":", -1).toList match {
      case id :: task :: args :: contentType :: rest if rest.length <= 1 =>
        for {
          readId <- decode(id).filter(_.nonEmpty)
          readTask <- decode(task).filter(_.nonEmpty)
          readType <- decode(contentType).filter(_.nonEmpty)
          readArgs <- if (args.isEmpty) Some(None) else bytes(args).map(Some(_))
          readKeywords <- rest.headOption.filter(_.nonEmpty).fold[Option[Option[String]]](Some(None))(decode(_).map(Some(_)))
        } yield Step(JobId(readId), TaskName(readTask), readArgs, ContentType(readType), readKeywords)
      case _ => None
    }

  private def encode(value: String): String = encoder.encodeToString(value.getBytes(UTF_8))

  private def decode(value: String): Option[String] = bytes(value).map(new String(_, UTF_8))

  private def bytes(value: String): Option[Array[Byte]] =
    try Some(decoder.decode(value))
    catch { case _: IllegalArgumentException => None }
}
