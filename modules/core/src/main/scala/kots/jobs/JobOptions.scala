package kots.jobs

import scala.concurrent.duration._

/** What a caller asks for when submitting, beyond the task and its argument. */
final case class JobOptions(
  ignoreResult: Boolean,
  trackStarted: Boolean,
  acksLate: Boolean,
  softTimeLimit: Option[FiniteDuration],
  hardTimeLimit: Option[FiniteDuration],
) {
  def ignoringResult: JobOptions = copy(ignoreResult = true)
  def trackingStarted: JobOptions = copy(trackStarted = true)
  def acknowledgingEarly: JobOptions = copy(acksLate = false)
  def acknowledgingLate: JobOptions = copy(acksLate = true)
  def withSoftTimeLimit(limit: FiniteDuration): JobOptions = copy(softTimeLimit = Some(limit))
  def withHardTimeLimit(limit: FiniteDuration): JobOptions = copy(hardTimeLimit = Some(limit))
}

object JobOptions {

  /** At-least-once by default: the job is acknowledged once it has run. */
  val default: JobOptions =
    JobOptions(
      ignoreResult = false,
      trackStarted = false,
      acksLate = true,
      softTimeLimit = None,
      hardTimeLimit = None,
    )

  private[jobs] val ignoreResultHeader: String = "job-ignore-result"
  private[jobs] val trackStartedHeader: String = "job-track-started"
  private[jobs] val acksLateHeader: String = "job-acks-late"
  private[jobs] val softLimitHeader: String = "job-soft-limit-ms"
  private[jobs] val hardLimitHeader: String = "job-hard-limit-ms"

  private[jobs] def headers(options: JobOptions): Map[String, String] =
    Map(
      ignoreResultHeader -> Some(options.ignoreResult.toString),
      trackStartedHeader -> Some(options.trackStarted.toString),
      acksLateHeader -> Some(options.acksLate.toString),
      softLimitHeader -> options.softTimeLimit.map(_.toMillis.toString),
      hardLimitHeader -> options.hardTimeLimit.map(_.toMillis.toString),
    ).collect { case (name, Some(value)) => name -> value }

  private[jobs] def read(headers: Map[String, String]): JobOptions =
    JobOptions(
      ignoreResult = flag(headers, ignoreResultHeader, default.ignoreResult),
      trackStarted = flag(headers, trackStartedHeader, default.trackStarted),
      acksLate = flag(headers, acksLateHeader, default.acksLate),
      softTimeLimit = limit(headers, softLimitHeader),
      hardTimeLimit = limit(headers, hardLimitHeader),
    )

  private def flag(headers: Map[String, String], name: String, absent: Boolean): Boolean =
    headers.get(name).fold(absent)(_ == "true")

  private def limit(headers: Map[String, String], name: String): Option[FiniteDuration] =
    headers.get(name).flatMap(_.toLongOption).filter(_ > 0).map(_.millis)
}
