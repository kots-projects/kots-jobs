package kots.jobs

import kots.messaging.Backoff

import scala.concurrent.duration._

/** What a caller asks for when submitting, beyond the task and its argument. */
final case class JobOptions(
  ignoreResult: Boolean,
  trackStarted: Boolean,
  acksLate: Boolean,
  softTimeLimit: Option[FiniteDuration],
  hardTimeLimit: Option[FiniteDuration],
  maxAttempts: Int,
  retryAfter: Option[FiniteDuration],
  countdown: Option[FiniteDuration],
  expiresAfter: Option[FiniteDuration],
) {
  def ignoringResult: JobOptions = copy(ignoreResult = true)
  def trackingStarted: JobOptions = copy(trackStarted = true)
  def acknowledgingEarly: JobOptions = copy(acksLate = false)
  def acknowledgingLate: JobOptions = copy(acksLate = true)
  def withSoftTimeLimit(limit: FiniteDuration): JobOptions = copy(softTimeLimit = Some(limit))
  def withHardTimeLimit(limit: FiniteDuration): JobOptions = copy(hardTimeLimit = Some(limit))
  def withMaxAttempts(attempts: Int): JobOptions = copy(maxAttempts = attempts max 1)
  def retryingAfter(delay: FiniteDuration): JobOptions = copy(retryAfter = Some(delay))
  def after(delay: FiniteDuration): JobOptions = copy(countdown = Some(delay))
  def expiringAfter(delay: FiniteDuration): JobOptions = copy(expiresAfter = Some(delay))
}

object JobOptions {

  /** At-least-once by default, three attempts, as the reference allows. */
  val default: JobOptions =
    JobOptions(
      ignoreResult = false,
      trackStarted = false,
      acksLate = true,
      softTimeLimit = None,
      hardTimeLimit = None,
      maxAttempts = 3,
      retryAfter = None,
      countdown = None,
      expiresAfter = None,
    )

  /** The delay before a failed job is offered again, per attempt. */
  val retryBackoff: Backoff = Backoff.default

  private[jobs] val ignoreResultHeader = "job-ignore-result"
  private[jobs] val trackStartedHeader = "job-track-started"
  private[jobs] val acksLateHeader = "job-acks-late"
  private[jobs] val softLimitHeader = "job-soft-limit-ms"
  private[jobs] val hardLimitHeader = "job-hard-limit-ms"
  private[jobs] val maxAttemptsHeader = "job-max-attempts"
  private[jobs] val retryAfterHeader = "job-retry-after-ms"
  private[jobs] val countdownHeader = "job-countdown-ms"
  private[jobs] val expiresAfterHeader = "job-expires-after-ms"

  private[jobs] def headers(options: JobOptions): Map[String, String] =
    Map(
      ignoreResultHeader -> Some(options.ignoreResult.toString),
      trackStartedHeader -> Some(options.trackStarted.toString),
      acksLateHeader -> Some(options.acksLate.toString),
      maxAttemptsHeader -> Some(options.maxAttempts.toString),
      softLimitHeader -> options.softTimeLimit.map(_.toMillis.toString),
      hardLimitHeader -> options.hardTimeLimit.map(_.toMillis.toString),
      retryAfterHeader -> options.retryAfter.map(_.toMillis.toString),
      countdownHeader -> options.countdown.map(_.toMillis.toString),
      expiresAfterHeader -> options.expiresAfter.map(_.toMillis.toString),
    ).collect { case (name, Some(value)) => name -> value }

  private[jobs] def read(headers: Map[String, String]): JobOptions =
    JobOptions(
      ignoreResult = flag(headers, ignoreResultHeader, default.ignoreResult),
      trackStarted = flag(headers, trackStartedHeader, default.trackStarted),
      acksLate = flag(headers, acksLateHeader, default.acksLate),
      softTimeLimit = limit(headers, softLimitHeader),
      hardTimeLimit = limit(headers, hardLimitHeader),
      maxAttempts = count(headers, maxAttemptsHeader, default.maxAttempts),
      retryAfter = limit(headers, retryAfterHeader),
      countdown = limit(headers, countdownHeader),
      expiresAfter = limit(headers, expiresAfterHeader),
    )

  private def flag(headers: Map[String, String], name: String, absent: Boolean): Boolean =
    headers.get(name).fold(absent)(_ == "true")

  private def count(headers: Map[String, String], name: String, absent: Int): Int =
    headers.get(name).flatMap(_.toIntOption).filter(_ > 0).getOrElse(absent)

  private def limit(headers: Map[String, String], name: String): Option[FiniteDuration] =
    headers.get(name).flatMap(_.toLongOption).filter(_ > 0).map(_.millis)
}
