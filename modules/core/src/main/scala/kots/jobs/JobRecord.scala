package kots.jobs

/** Why a job ended badly, without quoting anything it was given. */
final case class JobError(
  kind: String,
  description: String,
  trace: Option[String] = None,
  expected: Boolean = false,
)

object JobError {

  /** Reads an error as its type and its message, never its cause's input. */
  def of(error: Throwable): JobError =
    JobError(
      error.getClass.getName,
      Option(error.getMessage).getOrElse(error.getClass.getSimpleName),
      None,
    )

  /** The same, with the worker's stack. Discloses where the worker's code
    * lives, so a deployment asks for it rather than getting it. */
  def withTrace(error: Throwable, frames: Int): JobError =
    of(error).copy(trace =
      Some(error.getStackTrace.take(frames max 1).map(_.toString).mkString("\n"))
    )
}

/** What the store holds about one job. */
final case class JobRecord(
  id: JobId,
  task: TaskName,
  state: JobState,
  attempt: Int,
  result: Option[Array[Byte]],
  error: Option[JobError],
)

object JobRecord {

  def pending(id: JobId, task: TaskName): JobRecord =
    JobRecord(id, task, JobState.Pending, 0, None, None)

  def at(id: JobId, task: TaskName, state: JobState, attempt: Int): JobRecord =
    JobRecord(id, task, state, attempt, None, None)

  def succeeded(id: JobId, task: TaskName, attempt: Int, result: Array[Byte]): JobRecord =
    JobRecord(id, task, JobState.Success, attempt, Some(result), None)

  def failed(id: JobId, task: TaskName, attempt: Int, error: JobError): JobRecord =
    JobRecord(id, task, JobState.Failure, attempt, None, Some(error))

  def rejected(id: JobId, task: TaskName, attempt: Int, error: JobError): JobRecord =
    JobRecord(id, task, JobState.Rejected, attempt, None, Some(error))
}

/** Raised when a caller awaits a job that did not succeed. */
final case class JobDidNotSucceed(id: JobId, task: TaskName, state: JobState, error: Option[JobError])
  extends RuntimeException(
    s"job ${id.value} of ${task.value} ended ${state.name}" +
      error.fold("")(e => s": ${e.kind}: ${e.description}")
  )
