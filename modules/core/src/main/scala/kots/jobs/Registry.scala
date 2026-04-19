package kots.jobs

import cats.MonadThrow

/** Resolution from a task name to the task a worker should run. */
final class Registry[F[_]] private (tasks: Map[TaskName, ErasedTask[F]]) {

  def add(task: ErasedTask[F]): Registry[F] = new Registry(tasks.updated(task.name, task))

  def register[A, B](task: Task[F, A, B])(implicit F: MonadThrow[F]): Registry[F] =
    add(task.erased)

  def lookup(name: TaskName): Option[ErasedTask[F]] = tasks.get(name)

  def names: Set[TaskName] = tasks.keySet
}

object Registry {

  def empty[F[_]]: Registry[F] = new Registry[F](Map.empty)

  def of[F[_]](tasks: ErasedTask[F]*): Registry[F] = tasks.foldLeft(empty[F])(_ add _)
}
