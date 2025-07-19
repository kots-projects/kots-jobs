package kots.jobs

/** Where a job has got to. Ordered, so two writers agree which write stands. */
sealed abstract class JobState(val name: String, private[jobs] val precedence: Int) {

  /** Whether this state may replace the one already recorded. */
  def supersedes(current: JobState): Boolean = precedence <= current.precedence

  /** Whether the job has finished, however it finished. */
  def ready: Boolean = this match {
    case JobState.Success | JobState.Failure | JobState.Revoked => true
    case _ => false
  }
}

object JobState {

  case object Success extends JobState("success", 0)
  case object Failure extends JobState("failure", 1)
  case object Revoked extends JobState("revoked", 3)
  case object Started extends JobState("started", 4)
  case object Received extends JobState("received", 5)
  case object Rejected extends JobState("rejected", 6)
  case object Retry extends JobState("retry", 7)
  case object Pending extends JobState("pending", 8)

  val all: List[JobState] = List(Success, Failure, Revoked, Started, Received, Rejected, Retry, Pending)

  def byName(value: String): Option[JobState] = all.find(_.name == value)
}
