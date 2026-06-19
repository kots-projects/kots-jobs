package kots.jobs

import scala.concurrent.duration.FiniteDuration

/** Raised where a job was given time to clean up and did not finish. */
final case class SoftTimeLimitExceeded(task: TaskName, limit: FiniteDuration)
  extends RuntimeException(s"${task.value} passed its soft limit of $limit")

/** Raised where a job was stopped outright for running too long. */
final case class TimeLimitExceeded(task: TaskName, limit: FiniteDuration)
  extends RuntimeException(s"${task.value} passed its hard limit of $limit")

/** Raised where a job could no longer be settled, so it was stopped. */
final case class LeaseLost(message: String)
  extends RuntimeException(s"the hold on message $message could not be renewed")

/** Raised where the broker lost a delivery under its job, which comes back. */
final case class DeliveryLost(message: String)
  extends RuntimeException(s"the delivery of message $message was lost under its job")
