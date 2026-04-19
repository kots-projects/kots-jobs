package kots.jobs

import cats.Monad
import cats.syntax.all._
import kots.cache.Cache

/** Identity of one group's barrier. */
final case class ChordId(value: String)

/** What a group's members have produced so far. */
final case class ChordState(expected: Int, produced: Map[Int, Array[Byte]]) {

  def plus(index: Int, result: Array[Byte]): ChordState =
    copy(produced = produced.updated(index, result))

  def complete: Boolean = produced.size >= expected

  /** What the members produced, in the order the group named them. */
  def inOrder: List[Array[Byte]] =
    (0 until expected).toList.flatMap(produced.get)
}

/** Where one member of a group sits, what runs once they are all done, and
  * what runs after that: a chord whose body is a chain. */
final case class ChordRef(
  id: ChordId,
  index: Int,
  size: Int,
  callback: Step,
  andThen: List[Step] = Nil,
)

/** Counts a group in, atomically, so its callback runs exactly once. */
object Barrier {

  /** Records one member's result and says whether it completed the group. */
  def arrive[F[_]: Monad](
    store: Cache[F, ChordId, ChordState],
    chord: ChordRef,
    produced: Array[Byte],
  ): F[Option[List[Array[Byte]]]] =
    store.modify(chord.id) { held =>
      val before = held.getOrElse(ChordState(chord.size, Map.empty))
      val after = before.plus(chord.index, produced)
      val fires = !before.complete && after.complete
      (Some(after), if (fires) Some(after.inOrder) else None)
    }

  def forget[F[_]](store: Cache[F, ChordId, ChordState], id: ChordId): F[Unit] =
    store.remove(id)
}
