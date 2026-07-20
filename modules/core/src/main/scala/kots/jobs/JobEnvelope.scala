package kots.jobs

import kots.messaging.{Envelope, Message}

import scala.concurrent.duration._

/** A job as it travels: identity, task, arguments, options and its attempt. */
final case class JobEnvelope(
  id: JobId,
  task: TaskName,
  args: Array[Byte],
  options: JobOptions = JobOptions.default,
  attempt: Int = 1,
  expiresAt: Option[FiniteDuration] = None,
  stamps: Set[Stamp] = Set.empty,
  contentType: ContentType = ContentType.default,
  continuation: List[Step] = Nil,
  onSuccess: List[Step] = Nil,
  onError: List[Step] = Nil,
  headers: Map[String, String] = Map.empty,
  keywords: Option[String] = None,
  chord: Option[ChordRef] = None,
  seal: Option[String] = None,
) {

  /** The same envelope, carrying the seal given. */
  def sealedWith(value: String): JobEnvelope = copy(seal = Some(value))

  /** The same job, labelled so a whole branch can be revoked at once. */
  def stamped(stamp: Stamp): JobEnvelope = copy(stamps = stamps + stamp)

  /** The same job, carrying a header of the caller's own. */
  def carrying(name: String, value: String): JobEnvelope =
    copy(headers = headers.updated(name, value))

  /** Whether the job may not be started yet. */
  def early(now: FiniteDuration): Boolean = options.notBefore.exists(_ > now)


  /** The message a producer publishes, identity carried as headers. */
  def message: Message[Array[Byte]] =
    Message(
      args,
      Map(
        JobEnvelope.idHeader -> id.value,
        JobEnvelope.taskHeader -> task.value,
        JobEnvelope.attemptHeader -> attempt.toString,
      ) ++
        expiresAt.map(at => JobEnvelope.expiresAtHeader -> at.toMillis.toString) ++
        Map(JobEnvelope.contentTypeHeader -> contentType.value) ++
        (if (continuation.isEmpty) Map.empty
         else Map(JobEnvelope.continuationHeader -> Continuation.write(continuation))) ++
        (if (onSuccess.isEmpty) Map.empty
         else Map(JobEnvelope.onSuccessHeader -> Continuation.write(onSuccess))) ++
        (if (onError.isEmpty) Map.empty
         else Map(JobEnvelope.onErrorHeader -> Continuation.write(onError))) ++
        headers.map { case (name, value) => s"${JobEnvelope.headerPrefix}$name" -> value } ++
        chord.toList.flatMap(c =>
          Map(
            JobEnvelope.chordIdHeader -> c.id.value,
            JobEnvelope.chordIndexHeader -> c.index.toString,
            JobEnvelope.chordSizeHeader -> c.size.toString,
            JobEnvelope.chordCallbackHeader -> Continuation.write(c.callback :: c.andThen),
          )
        ) ++
        stamps.map(s => s"${JobEnvelope.stampPrefix}${s.name}" -> s.value) ++
        seal.map(JobEnvelope.sealHeader -> _) ++
        keywords.map(JobEnvelope.keywordsHeader -> _) ++
        JobOptions.headers(options),
      None,
    )

  /** The same job, published again as its next attempt. */
  def nextAttempt: JobEnvelope = copy(attempt = attempt + 1)

  /** Whether the budget this job was given still has an attempt left. */
  def mayRetry: Boolean = attempt < options.maxAttempts

  /** Whether the job is past the moment its caller said to stop caring. */
  def expired(now: FiniteDuration): Boolean = expiresAt.exists(_ <= now)
}

object JobEnvelope {

  val idHeader: String = "job-id"
  val taskHeader: String = "job-task"
  val attemptHeader: String = "job-attempt"
  val expiresAtHeader: String = "job-expires-at-ms"
  val stampPrefix: String = "job-stamp-"
  val contentTypeHeader: String = "job-content-type"
  val continuationHeader: String = "job-continuation"
  val onSuccessHeader: String = "job-on-success"
  val onErrorHeader: String = "job-on-error"
  val sealHeader: String = "job-seal"
  val headerPrefix: String = "job-header-"
  val keywordsHeader: String = "job-keywords"
  val chordIdHeader: String = "job-chord-id"
  val chordIndexHeader: String = "job-chord-index"
  val chordSizeHeader: String = "job-chord-size"
  val chordCallbackHeader: String = "job-chord-callback"

  /** Reads a received message as a job; an absent field is a parse failure. */
  def read(envelope: Envelope[Array[Byte]]): Either[JobFailure, JobEnvelope] =
    for {
      id <- field(envelope, idHeader)
      task <- field(envelope, taskHeader)
    } yield {
      val headers = envelope.message.headers
      JobEnvelope(
        JobId(id),
        TaskName(task),
        envelope.message.payload,
        JobOptions.read(headers),
        headers.get(attemptHeader).flatMap(_.toIntOption).filter(_ > 0).getOrElse(1),
        headers.get(expiresAtHeader).flatMap(_.toLongOption).map(_.millis),
        headers.collect {
          case (name, value) if name.startsWith(stampPrefix) =>
            Stamp(name.drop(stampPrefix.length), value)
        }.toSet,
        headers.get(contentTypeHeader).map(ContentType(_)).getOrElse(ContentType.default),
        headers.get(continuationHeader).fold(List.empty[Step])(Continuation.read),
        headers.get(onSuccessHeader).fold(List.empty[Step])(Continuation.read),
        headers.get(onErrorHeader).fold(List.empty[Step])(Continuation.read),
        headers.collect {
          case (name, value) if name.startsWith(headerPrefix) =>
            name.drop(headerPrefix.length) -> value
        },
        headers.get(keywordsHeader).filter(_.nonEmpty),
        for {
          id <- headers.get(chordIdHeader).filter(_.nonEmpty)
          index <- headers.get(chordIndexHeader).flatMap(_.toIntOption)
          size <- headers.get(chordSizeHeader).flatMap(_.toIntOption).filter(_ > 0)
          written <- headers.get(chordCallbackHeader).map(Continuation.read)
          callback <- written.headOption
        } yield ChordRef(ChordId(id), index, size, callback, written.drop(1)),
        headers.get(sealHeader).filter(_.nonEmpty),
      )
    }

  private def field(envelope: Envelope[Array[Byte]], name: String): Either[JobFailure, String] =
    envelope.message.headers.get(name).filter(_.nonEmpty).toRight(JobFailure.Malformed(name))
}
