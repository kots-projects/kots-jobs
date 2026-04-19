package kots.jobs

import munit.FunSuite

import java.time.{Instant, ZoneId, ZonedDateTime}

class CronSuite extends FunSuite {

  private def minutes(spec: String) = CronField.minute(spec)
  private def cron(expression: String) = Schedule.Cron.parse(expression)

  test("a star names every value of its field") {
    assertEquals(minutes("*"), Right(List.range(0, 60).toSet))
    assertEquals(CronField.hour("*"), Right(List.range(0, 24).toSet))
    assertEquals(CronField.dayOfMonth("*"), Right(List.range(1, 32).toSet))
    assertEquals(CronField.month("*"), Right(List.range(1, 13).toSet))
    assertEquals(CronField.dayOfWeek("*"), Right(List.range(0, 7).toSet))
  }

  test("a step over a star takes every nth value") {
    assertEquals(minutes("*/15"), Right(Set(0, 15, 30, 45)))
    assertEquals(CronField.hour("*/4"), Right(Set(0, 4, 8, 12, 16, 20)))
    assertEquals(CronField.dayOfMonth("*/3"), Right(Set(1, 4, 7, 10, 13, 16, 19, 22, 25, 28, 31)))
    assertEquals(CronField.month("*/2"), Right(Set(1, 3, 5, 7, 9, 11)))
  }

  test("a range names its ends and everything between") {
    assertEquals(minutes("5-8"), Right(Set(5, 6, 7, 8)))
    assertEquals(CronField.month("2-12/2"), Right(Set(2, 4, 6, 8, 10, 12)))
  }

  test("a range that ends before it starts wraps around the field") {
    assertEquals(CronField.hour("22-2"), Right(Set(22, 23, 0, 1, 2)))
  }

  test("a list names each of its parts") {
    assertEquals(minutes("0,30"), Right(Set(0, 30)))
    assertEquals(minutes("0,15-17,45"), Right(Set(0, 15, 16, 17, 45)))
  }

  test("a single value names only itself") {
    assertEquals(minutes("7"), Right(Set(7)))
  }

  test("days and months may be named instead of numbered") {
    assertEquals(CronField.dayOfWeek("sun"), Right(Set(0)))
    assertEquals(CronField.dayOfWeek("mon-fri"), Right(Set(1, 2, 3, 4, 5)))
    assertEquals(CronField.month("jan"), Right(Set(1)))
    assertEquals(CronField.month("dec"), Right(Set(12)))
    assertEquals(CronField.dayOfWeek("monday"), Right(Set(1)))
  }

  test("a field that is not a field is refused rather than guessed") {
    assert(minutes("").isLeft)
    assert(minutes("60").isLeft)
    assert(minutes("-1").isLeft)
    assert(minutes("*/").isLeft)
    assert(minutes("*/0").isLeft)
    assert(minutes("invented").isLeft)
    assert(CronField.dayOfMonth("0").isLeft)
    assert(CronField.month("13").isLeft)
  }

  test("an expression has five fields and is refused otherwise") {
    assert(cron("0 0 * *").isLeft)
    assert(cron("0 0 * * * *").isLeft)
    assert(cron("0 0 * * *").isRight)
  }

  test("an expression expands each of its fields") {
    val parsed = cron("*/30 9-17 * * mon-fri")
    assertEquals(parsed.map(_.minutes), Right(Set(0, 30)))
    assertEquals(parsed.map(_.hours), Right(Set(9, 10, 11, 12, 13, 14, 15, 16, 17)))
    assertEquals(parsed.map(_.daysOfWeek), Right(Set(1, 2, 3, 4, 5)))
  }

  test("sunday is day zero and day seven is refused, as the reference does") {
    assertEquals(cron("0 0 * * 0").map(_.daysOfWeek), Right(Set(0)))
    assertEquals(cron("0 0 * * sun").map(_.daysOfWeek), Right(Set(0)))
    assert(cron("0 0 * * 7").isLeft, "seven is above the last value of the field")
  }

  private val utc = ZoneId.of("UTC")

  private def at(text: String): Instant = Instant.parse(text)

  test("the next due moment is the first one strictly after the one given") {
    val hourly = Schedule.Cron.hourly(0)
    assertEquals(hourly.next(at("2026-03-01T10:30:00Z"), utc), Some(at("2026-03-01T11:00:00Z")))
    assertEquals(hourly.next(at("2026-03-01T11:00:00Z"), utc), Some(at("2026-03-01T12:00:00Z")))
  }

  test("a daily schedule crosses into the next day") {
    val daily = Schedule.Cron.daily(9, 30)
    assertEquals(daily.next(at("2026-03-01T10:00:00Z"), utc), Some(at("2026-03-02T09:30:00Z")))
  }

  test("a schedule that names both a weekday and a day of month takes either") {
    val both = Schedule.Cron.parse("0 0 1 * mon")
    val march = ZonedDateTime.parse("2026-03-02T00:00:00Z")
    assertEquals(both.map(_.due(march)), Right(true))
    assertEquals(both.map(_.due(ZonedDateTime.parse("2026-03-01T00:00:00Z"))), Right(true))
    assertEquals(both.map(_.due(ZonedDateTime.parse("2026-03-03T00:00:00Z"))), Right(false))
  }

  test("an interval schedule is due one interval later") {
    import scala.concurrent.duration._
    assertEquals(
      Schedule.Every(5.minutes).next(at("2026-03-01T10:00:00Z"), utc),
      Some(at("2026-03-01T10:05:00Z")),
    )
  }

  private val berlin = ZoneId.of("Europe/Berlin")

  test("a schedule set to an hour that is skipped does not fire that day") {
    val daily = Schedule.Cron.daily(2, 30)
    val fired = daily.next(at("2026-03-28T12:00:00Z"), berlin)
    assertEquals(fired.map(_.atZone(berlin).getDayOfMonth), Some(30), "it fired in an hour that did not exist")
    assertEquals(fired.map(_.atZone(berlin).getHour), Some(2))
  }

  test("a schedule set outside the skipped hour still fires that day") {
    val daily = Schedule.Cron.daily(4, 30)
    val fired = daily.next(at("2026-03-28T12:00:00Z"), berlin)
    assertEquals(fired.map(_.atZone(berlin).getDayOfMonth), Some(29))
    assertEquals(fired.map(_.atZone(berlin).getHour), Some(4))
  }

  test("a schedule set to an hour that happens twice fires once") {
    val daily = Schedule.Cron.daily(2, 30)
    val fired = daily.next(at("2026-10-24T12:00:00Z"), berlin)
    assertEquals(fired.map(_.atZone(berlin).getDayOfMonth), Some(25))
    assertEquals(fired.map(_.atZone(berlin).getHour), Some(2))
    val following = fired.flatMap(daily.next(_, berlin))
    assertEquals(following.map(_.atZone(berlin).getDayOfMonth), Some(26), "it fired twice in the repeated hour")
  }

  test("a schedule with no due moment in a year reports none") {
    val impossible = Schedule.Cron(Set(0), Set(0), Set(30), Set(2), Schedule.Cron.everyDayOfWeek)
    assertEquals(impossible.next(at("2026-03-01T00:00:00Z"), utc), None)
  }
}
