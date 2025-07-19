package kots.jobs

import kots.messaging.Codec

/** One step of a composition as it travels: enough to run it, and no more. */
final case class Step(
  id: JobId,
  task: TaskName,
  args: Option[Array[Byte]],
  contentType: ContentType,
) {

  /** The arguments this step runs on, given what the step before produced. */
  def argsGiven(produced: Array[Byte]): Array[Byte] = args.getOrElse(produced)
}

/** A task with the options it is submitted under, ready to be composed. */
final case class Signature[F[_], A, B](
  task: Task[F, A, B],
  options: JobOptions,
  stamps: Set[Stamp],
  bound: Option[A],
) {

  /** Binds the argument, so this step ignores what the step before produced. */
  def of(value: A): Signature[F, A, B] = copy(bound = Some(value))

  def withOptions(value: JobOptions): Signature[F, A, B] = copy(options = value)

  def stamped(stamp: Stamp): Signature[F, A, B] = copy(stamps = stamps + stamp)

  private[jobs] def step(id: JobId): Step =
    Step(id, task.name, bound.map(task.args.encode), task.contentType)

  /** This step, then that one on what this produced. */
  def andThen[C](next: Signature[F, B, C]): Chain[F, A, C] =
    Chain(this, List(next.step(JobId("unassigned"))), next.task.result)
}

object Signature {

  /** A step that runs on what the step before it produced. */
  def of[F[_], A, B](task: Task[F, A, B]): Signature[F, A, B] =
    Signature(task, task.options, Set.empty, None)

  /** A step that runs on the argument given here, whatever precedes it. */
  def of[F[_], A, B](task: Task[F, A, B], value: A): Signature[F, A, B] =
    of(task).of(value)
}

/** Steps run in order, each on what the one before it produced. */
final case class Chain[F[_], A, B](
  head: Signature[F, A, _],
  private[jobs] val tail: List[Step],
  private[jobs] val resultCodec: Codec[B],
) {

  /** The chain, then that step on what the chain produced. */
  def andThen[C](next: Signature[F, B, C]): Chain[F, A, C] =
    Chain(head, tail :+ next.step(JobId("unassigned")), next.task.result)

  /** How many jobs this chain will run. */
  def length: Int = 1 + tail.length
}
