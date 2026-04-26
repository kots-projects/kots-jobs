package kots.jobs

import kots.messaging.Decoder

/** One step of a composition as it travels: enough to run it, and no more. */
final case class Step(
  id: JobId,
  task: TaskName,
  args: Option[Array[Byte]],
  contentType: ContentType,
  keywords: Option[String] = None,
) {

  /** The arguments this step runs on, given what the step before produced. */
  def argsGiven(produced: Array[Byte]): Array[Byte] = args.getOrElse(produced)
}

/** A task with the options it is submitted under, ready to be composed.
  * It holds what it needs to publish rather than the task itself, so a step
  * may be adapted to a different argument without changing what runs. */
final case class Signature[F[_], A, B](
  name: TaskName,
  encode: A => Array[Byte],
  result: Decoder[B],
  contentType: ContentType,
  options: JobOptions,
  stamps: Set[Stamp],
  bound: Option[A],
) {

  /** Binds the argument, so this step ignores what the step before produced. */
  def of(value: A): Signature[F, A, B] = copy(bound = Some(value))

  def withOptions(value: JobOptions): Signature[F, A, B] = copy(options = value)

  def stamped(stamp: Stamp): Signature[F, A, B] = copy(stamps = stamps + stamp)

  /** The same step, taking a different argument and completing it here. This
    * is what the reference's partial application does: some of the work is
    * fixed at the call site and the rest arrives from upstream. */
  def contramap[C](f: C => A): Signature[F, C, B] =
    Signature(name, (value: C) => encode(f(value)), result, contentType, options, stamps, None)

  /** The arguments this step publishes, given what a caller passed. */
  def argsFor(value: A): Array[Byte] = encode(bound.getOrElse(value))

  private[jobs] def step(id: JobId): Step = Step(id, name, bound.map(encode), contentType)

  /** This step, then that one on what this produced. */
  def andThen[C](next: Signature[F, B, C]): Chain[F, A, C] =
    Chain(this, List(next.step(JobId("unassigned"))), List(next.stamps), next.result)
}

object Signature {

  /** A step that runs on what the step before it produced. */
  def of[F[_], A, B](task: Task[F, A, B]): Signature[F, A, B] =
    Signature(
      task.name,
      task.args.encode,
      task.result,
      task.contentType,
      task.options,
      Set.empty,
      None,
    )

  /** A step that runs on the argument given here, whatever precedes it. */
  def of[F[_], A, B](task: Task[F, A, B], value: A): Signature[F, A, B] = of(task).of(value)
}

/** Steps run in order, each on what the one before it produced. */
final case class Chain[F[_], A, B](
  head: Signature[F, A, _],
  private[jobs] val tail: List[Step],
  private[jobs] val tailStamps: List[Set[Stamp]],
  private[jobs] val resultCodec: Decoder[B],
) {

  /** The chain, then that step on what the chain produced. */
  def andThen[C](next: Signature[F, B, C]): Chain[F, A, C] =
    Chain(head, tail :+ next.step(JobId("unassigned")), tailStamps :+ next.stamps, next.result)

  /** The chain, then that whole chain on what this one produced. */
  def andThen[C](next: Chain[F, B, C]): Chain[F, A, C] =
    Chain(
      head,
      tail ++ (next.head.step(JobId("unassigned")) :: next.tail),
      tailStamps ++ (next.head.stamps :: next.tailStamps),
      next.resultCodec,
    )

  /** The same chain with the stamp on every step, which is what the
    * reference's stamping visitor does to a whole composition. */
  def stamped(stamp: Stamp): Chain[F, A, B] =
    copy(head = head.stamped(stamp), tailStamps = tailStamps.map(_ + stamp))

  /** How many jobs this chain will run. */
  def length: Int = 1 + tail.length
}
