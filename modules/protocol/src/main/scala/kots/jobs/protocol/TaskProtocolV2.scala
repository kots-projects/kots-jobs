package kots.jobs.protocol

import io.circe.{Json, parser}
import kots.jobs._
import kots.messaging.{Destination, Envelope, Message, MessageProperties}

import java.nio.charset.StandardCharsets.UTF_8
import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneOffset}
import scala.concurrent.duration._

/** The reference implementation's own message: identity and options in the
  * headers, positional and keyword arguments in the body. */
object TaskProtocolV2 {

  val contentType: ContentType = ContentType("application/json")
  private val iso = DateTimeFormatter.ISO_OFFSET_DATE_TIME.withZone(ZoneOffset.UTC)

  private def text(value: String): Json = Json.fromString(value)

  private def moment(at: FiniteDuration): String = iso.format(Instant.ofEpochMilli(at.toMillis))

  private[protocol] def attemptAfter(retries: Int): Either[JobFailure, Int] =
    if (retries >= 0 && retries < Int.MaxValue) Right(retries + 1)
    else Left(JobFailure.Malformed("retries"))

  private[protocol] def instant(moment: String): Option[FiniteDuration] =
    try Some(java.time.OffsetDateTime.parse(moment).toInstant.toEpochMilli.millis)
    catch { case _: RuntimeException => None }

  /** The group callback this format names is not carried either way: the
    * independent implementation does not implement it, and the two count
    * their barriers in different places. A foreign message that names one is
    * read, and the naming is carried into the headers so nothing treats it
    * as an ordinary job by accident. */
  private[protocol] val chordIsNotCarried: String = "chord"

  /** A header with no value is left out rather than written as the word
    * null. A transport carries header values as text, so a null written
    * through one arrives as four characters that a reader then tries to
    * parse as whatever that header holds. */
  /** Writes a job as a message the reference implementation would execute.
    * A job whose arguments are already a json array crosses as that list of
    * positional arguments; anything else crosses as a list of one. */
  def write(job: JobEnvelope, origin: String): Message[Array[Byte]] = {
    val headers = List(
      "lang" -> text("py"),
      "task" -> text(job.task.value),
      "id" -> text(job.id.value),
      "root_id" -> text(job.id.value),
      "retries" -> Json.fromInt(job.attempt - 1),
      "origin" -> text(origin),
      "ignore_result" -> Json.fromBoolean(job.options.ignoreResult),
      "timelimit" -> timelimit(job),
      "eta" -> Json.Null,
      "expires" -> job.expiresAt.fold(Json.Null)(at => text(moment(at))),
      "group" -> Json.Null,
      "parent_id" -> Json.Null,
      "shadow" -> Json.Null,
      "argsrepr" -> Json.Null,
      "kwargsrepr" -> Json.Null,
      "stamped_headers" -> (
        if (job.stamps.isEmpty) Json.Null
        else Json.arr(job.stamps.toList.map(_.name).sorted.map(text): _*)
      ),
      "stamps" -> Json.obj(job.stamps.toList.sortBy(_.name).map(s => s.name -> text(s.value)): _*),
    )

    val body = Json.arr(
      positional(job),
      keywords(job),
      Json.obj(
        "callbacks" -> Embedded.listed(job.onSuccess),
        "errbacks" -> Embedded.listed(job.onError),
        "chain" -> Embedded.listed(job.continuation.reverse),
        "chord" -> Json.Null,
      ),
    )

    Message(
      body.noSpaces.getBytes(UTF_8),
      headers.collect {
        case (name, value) if !value.isNull =>
          name -> (if (value.isString) value.asString.getOrElse("") else value.noSpaces)
      }.toMap,
      None,
      MessageProperties.default
        .withContentType(contentType.value)
        .withCorrelationId(job.id.value)
        .copy(replyTo = Destination.parse(job.id.value).toOption)
        .withPersistent(true)
        .withPriority(0),
    )
  }

  /** The two limits, as the format holds them: the hard one first. Where
    * neither is set the header is not written at all, because a transport
    * that carries headers as text cannot express the pair of nothings the
    * format would otherwise want, and a reader on the other side then
    * refuses the message rather than the header (JOB-83). */
  private def timelimit(job: JobEnvelope): Json =
    if (job.options.hardTimeLimit.isEmpty && job.options.softTimeLimit.isEmpty) Json.Null
    else
      Json.arr(
        job.options.hardTimeLimit.fold(Json.Null)(limit => Json.fromLong(limit.toSeconds)),
        job.options.softTimeLimit.fold(Json.Null)(limit => Json.fromLong(limit.toSeconds)),
      )

  /** The positional arguments this job crosses with. */
  private def positional(job: JobEnvelope): Json = {
    val written = new String(job.args, UTF_8)
    parser.parse(written).toOption.filter(_.isArray).getOrElse(Json.arr(text(written)))
  }

  /** The keyword arguments this job crosses with. */
  private def keywords(job: JobEnvelope): Json =
    job.keywords.flatMap(parser.parse(_).toOption).filter(_.isObject).getOrElse(Json.obj())

  /** Reads a message the reference implementation wrote. A message that is
    * not one is a parse failure, never a guess. */
  def read(envelope: Envelope[Array[Byte]]): Either[JobFailure, JobEnvelope] = {
    val headers = envelope.message.headers

    def required(name: String): Either[JobFailure, String] =
      headers.get(name).filter(_.nonEmpty).toRight(JobFailure.Malformed(name))

    for {
      id <- required("id")
      task <- required("task")
      body <- parser
        .parse(new String(envelope.message.payload, UTF_8))
        .left
        .map(_ => JobFailure.Undecodable(TaskName(task)))
      parts <- body.asArray.filter(_.length >= 2).toRight(JobFailure.Undecodable(TaskName(task)))
      args <- parts.headOption.flatMap(_.asArray).toRight(JobFailure.Undecodable(TaskName(task)))
      written = Json.arr(args.toSeq: _*).noSpaces
      keywords = parts.lift(1).flatMap(_.asObject).map(Json.fromJsonObject(_).noSpaces).filter(_ != "{}")
      embed = parts.lift(2).flatMap(_.asObject)
      held = JobId(id)
      chain = Embedded.steps(embed.flatMap(_("chain")), held, reversed = true)
      grouped = embed.flatMap(_("chord")).filterNot(_.isNull).map(_.noSpaces)
      callbacks = Embedded.steps(embed.flatMap(_("callbacks")), held, reversed = false)
      errbacks = Embedded.steps(embed.flatMap(_("errbacks")), held, reversed = false)
      retries <- headers
        .get("retries")
        .filter(held => held.nonEmpty && held != "null")
        .fold[Either[JobFailure, Int]](Right(0))(_.toIntOption.toRight(JobFailure.Malformed("retries")))
      attempt <- TaskProtocolV2.attemptAfter(retries)
      limits = headers.get("timelimit").flatMap(parser.parse(_).toOption).flatMap(_.asArray)
      hard = limits.flatMap(_.lift(0)).flatMap(_.asNumber).map(_.toDouble.toLong.seconds)
      soft = limits.flatMap(_.lift(1)).flatMap(_.asNumber).map(_.toDouble.toLong.seconds)
      stamps = headers.collect {
        case (name, value) if name == "stamps" =>
          parser
            .parse(value)
            .toOption
            .flatMap(_.asObject)
            .map(_.toList.flatMap { case (key, json) => json.asString.map(Stamp(key, _)) })
            .getOrElse(Nil)
      }.flatten.toSet
    } yield JobEnvelope(
      JobId(id),
      TaskName(task),
      written.getBytes(UTF_8),
      JobOptions.default.copy(
        ignoreResult = headers.get("ignore_result").contains("true"),
        softTimeLimit = soft,
        hardTimeLimit = hard,
        notBefore = headers.get("eta").filter(_.nonEmpty).filter(_ != "null").flatMap(instant),
      ),
      attempt,
      headers.get("expires").filter(_.nonEmpty).filter(_ != "null").flatMap(instant),
      stamps,
      contentType,
      chain,
      callbacks,
      errbacks,
      headers.filterNot { case (name, value) => TaskProtocolV2.known(name) || value == "null" } ++
        grouped.map("chord" -> _),
      keywords,
    )
  }

  /** The headers this codec reads itself. Anything else a foreign producer
    * sent is carried through rather than dropped. */
  private[protocol] val known: Set[String] =
    Set(
      "lang",
      "task",
      "id",
      "root_id",
      "retries",
      "timelimit",
      "eta",
      "expires",
      "ignore_result",
      "stamps",
      "stamped_headers",
    )
}
