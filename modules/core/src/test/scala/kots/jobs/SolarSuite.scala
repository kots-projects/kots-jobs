package kots.jobs

import munit.FunSuite

import java.time.{Instant, LocalDate, ZoneId}

/** What the sun's arithmetic must satisfy whatever its precision. */
class SolarSuite extends FunSuite {

  private val utc = ZoneId.of("UTC")
  private val equator = Place(0.0d, 0.0d)
  private val london = Place(51.5074d, -0.1278d)
  private val tromso = Place(69.6492d, 18.9553d)
  private val equinox = LocalDate.parse("2026-03-20")
  private val midsummer = LocalDate.parse("2026-06-21")
  private val midwinter = LocalDate.parse("2026-12-21")

  private def minutes(event: SolarEvent, day: LocalDate, place: Place): Double =
    Solar.minutesUtc(event, day, place).getOrElse(fail(s"${event.name} does not happen that day"))

  test("on the equator at an equinox the day is twelve hours and a few minutes") {
    val sunrise = minutes(SolarEvent.Sunrise, equinox, equator)
    val sunset = minutes(SolarEvent.Sunset, equinox, equator)
    val length = sunset - sunrise
    assert(length > 720d, s"an equinox day on the equator was $length minutes, under twelve hours")
    assert(length < 735d, s"an equinox day on the equator was $length minutes, well over twelve")
  }

  test("solar noon at the meridian is within the equation of time of midday") {
    List(equinox, midsummer, midwinter).foreach { day =>
      val noon = minutes(SolarEvent.SolarNoon, day, equator)
      assert(math.abs(noon - 720d) < 17d, s"noon on $day was $noon minutes from midnight")
    }
  }

  test("noon is midway between sunrise and sunset") {
    List(equinox, midsummer, midwinter).foreach { day =>
      val sunrise = minutes(SolarEvent.Sunrise, day, london)
      val noon = minutes(SolarEvent.SolarNoon, day, london)
      val sunset = minutes(SolarEvent.Sunset, day, london)
      assert(math.abs((sunrise + sunset) / 2d - noon) < 1d, s"noon is not midway on $day")
    }
  }

  test("the darker the definition of dawn, the earlier it is") {
    val order = List(
      SolarEvent.DawnAstronomical,
      SolarEvent.DawnNautical,
      SolarEvent.DawnCivil,
      SolarEvent.Sunrise,
    ).map(minutes(_, equinox, london))
    assertEquals(order, order.sorted, s"dawn is not ordered: $order")
  }

  test("the darker the definition of dusk, the later it is") {
    val order = List(
      SolarEvent.Sunset,
      SolarEvent.DuskCivil,
      SolarEvent.DuskNautical,
      SolarEvent.DuskAstronomical,
    ).map(minutes(_, equinox, london))
    assertEquals(order, order.sorted, s"dusk is not ordered: $order")
  }

  test("in the northern summer the day is longer than in winter") {
    def length(day: LocalDate): Double =
      minutes(SolarEvent.Sunset, day, london) - minutes(SolarEvent.Sunrise, day, london)
    assert(length(midsummer) > length(midwinter) + 300d, "summer is not longer than winter")
    assert(length(equinox) > 700d && length(equinox) < 740d, s"an equinox day is ${length(equinox)}")
  }

  test("far enough north the sun does not set in midsummer nor rise in midwinter") {
    assertEquals(Solar.minutesUtc(SolarEvent.Sunset, midsummer, tromso), None)
    assertEquals(Solar.minutesUtc(SolarEvent.Sunrise, midwinter, tromso), None)
    assert(Solar.minutesUtc(SolarEvent.SolarNoon, midsummer, tromso).isDefined, "noon always happens")
  }

  test("moving east brings noon earlier in universal time, four minutes a degree") {
    val here = minutes(SolarEvent.SolarNoon, equinox, Place(0d, 0d))
    val east = minutes(SolarEvent.SolarNoon, equinox, Place(0d, 15d))
    assert(math.abs((here - east) - 60d) < 0.5d, s"fifteen degrees east moved noon by ${here - east}")
  }

  test("a solar schedule gives the next time that event happens") {
    val schedule = Schedule.Sun(SolarEvent.Sunrise, london)
    val from = Instant.parse("2026-03-20T12:00:00Z")
    val next = schedule.next(from, utc).getOrElse(fail("no sunrise was found"))
    assert(next.isAfter(from), "the next sunrise is not after the moment given")
    assertEquals(next.atZone(utc).toLocalDate, LocalDate.parse("2026-03-21"))
  }

  test("a solar schedule skips the days on which its event does not happen") {
    val schedule = Schedule.Sun(SolarEvent.Sunset, tromso)
    val from = Instant.parse("2026-06-21T12:00:00Z")
    val next = schedule.next(from, utc).getOrElse(fail("no sunset was ever found"))
    assert(
      next.atZone(utc).toLocalDate.isAfter(LocalDate.parse("2026-07-20")),
      s"a sunset was claimed on $next, inside the midnight sun",
    )
  }

  test("every event is found under the name the reference gives it") {
    SolarEvent.all.foreach(event => assertEquals(SolarEvent.byName(event.name), Some(event)))
    assertEquals(SolarEvent.byName("midnight"), None)
    assertEquals(SolarEvent.all.length, 9)
  }
}
