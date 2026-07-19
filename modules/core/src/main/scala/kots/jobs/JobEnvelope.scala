package kots.jobs

import kots.messaging.{Envelope, Message}

/** A job as it travels: its identity, the task, its arguments and its options. */
final case class JobEnvelope(
  id: JobId,
  task: TaskName,
  args: Array[Byte],
  options: JobOptions = JobOptions.default,
) {

  /** The message a producer publishes, identity carried as headers. */
  def message: Message[Array[Byte]] =
    Message(
      args,
      Map(JobEnvelope.idHeader -> id.value, JobEnvelope.taskHeader -> task.value) ++
        JobOptions.headers(options),
      None,
    )
}

object JobEnvelope {

  val idHeader: String = "job-id"
  val taskHeader: String = "job-task"

  /** Reads a received message as a job; an absent field is a parse failure. */
  def read(envelope: Envelope[Array[Byte]]): Either[JobFailure, JobEnvelope] =
    for {
      id <- field(envelope, idHeader)
      task <- field(envelope, taskHeader)
    } yield JobEnvelope(
      JobId(id),
      TaskName(task),
      envelope.message.payload,
      JobOptions.read(envelope.message.headers),
    )

  private def field(envelope: Envelope[Array[Byte]], name: String): Either[JobFailure, String] =
    envelope.message.headers.get(name).filter(_.nonEmpty).toRight(JobFailure.Malformed(name))
}
