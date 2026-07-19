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
final case class Routes(
  byTask: Map[TaskName, Route],
  default: Route,
  router: Option[TaskName => Option[Route]] = None,
  extra: Set[Destination] = Set.empty,
) {

  /** Asks this function first, which is the reference's callable router. */
  def routedBy(decide: TaskName => Option[Route]): Routes = copy(router = Some(decide))

  def to(task: TaskName, route: Route): Routes = copy(byTask = byTask.updated(task, route))

  /** Every destination a router may answer with must be declared too. */
  def including(destinations: Set[Destination]): Routes = copy(extra = extra ++ destinations)

  def to(task: TaskName, destination: Destination): Routes = to(task, Route(destination))

  def of(task: TaskName): Route =
    router.flatMap(_(task)).orElse(byTask.get(task)).getOrElse(default)

  /** Every destination this table names, the default included. */
  def destinations: Set[Destination] =
    byTask.values.map(_.destination).toSet ++ extra + default.destination

  /** Declares what this table names, and nothing it does not. */
  def declare[F[_]: Monad](admin: Admin[F]): F[Unit] =
    destinations.toList.sortBy(_.name).traverse_(admin.declare)
}

object Routes {

  def to(destination: Destination): Routes = Routes(Map.empty, Route(destination))
}
