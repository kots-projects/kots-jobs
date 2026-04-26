package kots.jobs

import kots.messaging.Decoder

/** Jobs that run at the same time, each on its own. */
final case class Group[F[_], A, B](
  members: List[Signature[F, A, B]],
  private[jobs] val resultCodec: Decoder[B],
) {

  def size: Int = members.length

  /** The group, and one job on all of its results once they are all in. */
  def andThen[C](callback: Signature[F, List[B], C]): Chord[F, A, B, C] =
    Chord(this, callback, Nil, callback.result)

  /** The same group with the stamp on every member, which is what the
    * reference's stamping visitor does to a whole composition. */
  def stamped(stamp: Stamp): Group[F, A, B] =
    copy(members = members.map(_.stamped(stamp)))
}

object Group {

  /** One task over many arguments, each argument its own job. */
  def of[F[_], A, B](task: Task[F, A, B], values: List[A]): Group[F, A, B] =
    Group(values.map(Signature.of(task, _)), task.result)

  /** Many signatures, which need not be of the same task. */
  def ofAll[F[_], A, B](codec: Decoder[B], members: List[Signature[F, A, B]]): Group[F, A, B] =
    Group(members, codec)

  /** One task over pairs of arguments, which is the reference's starmap:
    * the same task over a sequence whose elements it takes apart. */
  def starmap[F[_], A, B, C](task: Task[F, (A, B), C], pairs: List[(A, B)]): Group[F, (A, B), C] =
    of(task, pairs)

  /** One task over many arguments, which is the reference's map. */
  def map[F[_], A, B](task: Task[F, A, B], values: List[A]): Group[F, A, B] = of(task, values)

  /** One task over the arguments in batches, each batch its own job. */
  def chunks[F[_], A, B](
    task: Task[F, List[A], B],
    values: List[A],
    size: Int,
  ): Group[F, List[A], B] =
    of(task, values.grouped(size max 1).toList)
}

/** A group, and the job that runs on everything the group produced. */
final case class Chord[F[_], A, B, C](
  group: Group[F, A, B],
  callback: Signature[F, List[B], _],
  private[jobs] val after: List[Step],
  private[jobs] val resultCodec: Decoder[C],
) {

  /** The chord, then that step on what its body produced. A chord whose body
    * is a chain is what nesting a chain inside a chord means. */
  def andThen[D](next: Signature[F, C, D]): Chord[F, A, B, D] =
    Chord(group, callback, after :+ next.step(JobId("unassigned")), next.result)

  /** How many jobs run once the group is in. */
  def bodyLength: Int = 1 + after.length
}
