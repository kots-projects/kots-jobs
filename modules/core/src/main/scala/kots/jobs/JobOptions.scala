package kots.jobs

/** What a caller asks for when submitting, beyond the task and its argument. */
final case class JobOptions(ignoreResult: Boolean, trackStarted: Boolean) {
  def ignoringResult: JobOptions = copy(ignoreResult = true)
  def trackingStarted: JobOptions = copy(trackStarted = true)
}

object JobOptions {

  val default: JobOptions = JobOptions(ignoreResult = false, trackStarted = false)

  private[jobs] val ignoreResultHeader: String = "job-ignore-result"
  private[jobs] val trackStartedHeader: String = "job-track-started"

  private[jobs] def headers(options: JobOptions): Map[String, String] =
    Map(
      ignoreResultHeader -> options.ignoreResult,
      trackStartedHeader -> options.trackStarted,
    ).collect { case (name, true) => name -> "true" }

  private[jobs] def read(headers: Map[String, String]): JobOptions =
    JobOptions(
      ignoreResult = headers.get(ignoreResultHeader).contains("true"),
      trackStarted = headers.get(trackStartedHeader).contains("true"),
    )
}
