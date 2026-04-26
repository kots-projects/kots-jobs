package kots.jobs

import cats.{Eq, Monoid}
import cats.data.Writer
import cats.kernel.laws.discipline.MonoidTests
import cats.syntax.all._
import munit.DisciplineSuite
import org.scalacheck.{Arbitrary, Gen}

import java.time.Instant

/** The monoid laws of an event sink, and the order it emits in. */
final class EventsMonoidSuite extends DisciplineSuite {

  private type Told[A] = Writer[Vector[String], A]

  private def labelled(label: String): Events[Told] =
    new Events[Told] {
      def emit(event: JobEvent): Told[Unit] = Writer.tell(Vector(s"$label:${event.at.toEpochMilli}"))
    }

  private val sample: List[JobEvent] =
    List(1L, 2L, 3L).map(at => JobEvent.WorkerHeartbeat("w", Instant.ofEpochMilli(at)))

  private implicit val arbitraryEvents: Arbitrary[Events[Told]] =
    Arbitrary(
      Gen.frequency(
        1 -> Gen.const(Events.noop[Told]),
        4 -> Gen.listOfN(3, Gen.alphaChar).map(chars => labelled(chars.mkString)),
      )
    )

  private implicit val eqEvents: Eq[Events[Told]] =
    Eq.by(events => sample.traverse_(events.emit).written)

  checkAll("Events[Writer]", MonoidTests[Events[Told]].monoid)

  test("a combined sink emits to the first, then the second, per event") {
    val both = Monoid[Events[Told]].combine(labelled("a"), labelled("b"))
    assertEquals(sample.take(2).traverse_(both.emit).written, Vector("a:1", "b:1", "a:2", "b:2"))
  }

  test("the empty sink emits nothing") {
    assertEquals(sample.traverse_(Monoid[Events[Told]].empty.emit).written, Vector.empty[String])
  }
}
