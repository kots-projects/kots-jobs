package kots.jobs

import kots.messaging.Codec

/** Jobs that run at the same time, each on its own. */
final case class Group[F[_], A, B](
  members: List[Signature[F, A, B]],
  private[jobs] val resultCodec: Codec[B],
) {

  def size: Int = members.length

  /** The group, and one job on all of its results once they are all in. */
  def andThen[C](callback: Signature[F, List[B], C]): Chord[F, A, B, C] =
    Chord(this, callback)
}

object Group {

  /** One task over many arguments, each argument its own job. */
  def of[F[_], A, B](task: Task[F, A, B], values: List[A]): Group[F, A, B] =
    Group(values.map(Signature.of(task, _)), task.result)

  /** Many signatures, which need not be of the same task. */
  def ofAll[F[_], A, B](codec: Codec[B], members: List[Signature[F, A, B]]): Group[F, A, B] =
    Group(members, codec)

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
  callback: Signature[F, List[B], C],
)
