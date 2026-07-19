package kots.jobs

import cats.Monad
import cats.syntax.all._
import kots.messaging.{Admin, Destination, MessageKey}

/** Where a task's jobs are published, and what the broker is told about it. */
final case class Route(
  destination: Destination,
  priority: Option[Int] = None,
  key: Option[MessageKey] = None,
) {
  def withPriority(value: Int): Route = copy(priority = Some(value))
  def orderedBy(value: MessageKey): Route = copy(key = Some(value))
}

/** The table a client reads to decide where a job goes. */
final case class Routes(byTask: Map[TaskName, Route], default: Route) {

  def to(task: TaskName, route: Route): Routes = copy(byTask = byTask.updated(task, route))

  def to(task: TaskName, destination: Destination): Routes = to(task, Route(destination))

  def of(task: TaskName): Route = byTask.getOrElse(task, default)

  /** Every destination this table names, the default included. */
  def destinations: Set[Destination] = byTask.values.map(_.destination).toSet + default.destination

  /** Declares what this table names, and nothing it does not. */
  def declare[F[_]: Monad](admin: Admin[F]): F[Unit] =
    destinations.toList.sortBy(_.name).traverse_(admin.declare)
}

object Routes {

  def to(destination: Destination): Routes = Routes(Map.empty, Route(destination))
}
