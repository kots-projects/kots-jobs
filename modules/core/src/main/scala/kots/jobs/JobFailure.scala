package kots.jobs

/** Why a received message could not become a running job. */
sealed abstract class JobFailure(description: String) extends RuntimeException(description)

object JobFailure {

  /** The envelope lacks a field every job carries. */
  final case class Malformed(field: String) extends JobFailure(s"envelope field absent: $field")

  /** The name the envelope carries resolves to no registered task. */
  final case class UnknownTask(name: TaskName)
    extends JobFailure(s"task not registered: ${name.value}")

  /** The arguments do not parse and never will; the description omits them. */
  final case class Undecodable(name: TaskName)
    extends JobFailure(s"arguments do not parse for ${name.value}")

  /** The arguments arrived in a form this task will not read. */
  final case class ContentTypeRefused(name: TaskName, offered: ContentType)
    extends JobFailure(s"${name.value} will not read ${offered.value}")

  /** The table names no destination for this task. */
  final case class Unroutable(name: TaskName, destination: String)
    extends JobFailure(s"no producer open for ${name.value} at $destination")
}

/** Raised inside a job that was told to stop while it was running. */
final case class JobRevoked(id: JobId, task: TaskName)
  extends RuntimeException(s"job ${id.value} of ${task.value} was revoked")
