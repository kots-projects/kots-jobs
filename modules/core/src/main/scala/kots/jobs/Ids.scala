package kots.jobs

/** Stable name a task is registered and routed under. */
final case class TaskName(value: String)

/** Identity of one execution of a task. */
final case class JobId(value: String)
