package kots.jobs

import java.time.{Instant, LocalDate, LocalDateTime, ZoneId, ZonedDateTime}
import scala.jdk.CollectionConverters._
import scala.concurrent.duration.FiniteDuration

/** When a recurring job is next due. */
sealed trait Schedule {

  /** The first moment strictly after the one given at which this is due. */
  def next(after: Instant, zone: ZoneId): Option[Instant]
}

object Schedule {

  /** Due every interval, counted from the last time it was due. */
  final case class Every(interval: FiniteDuration) extends Schedule {
    def next(after: Instant, zone: ZoneId): Option[Instant] =
      Some(after.plusNanos(interval.toNanos max 1L))
  }

  /** Due at a moment of the sun's day, for a place on the surface. */
  final case class Sun(event: SolarEvent, place: Place) extends Schedule {

    private val searchDays = 400

    def next(after: Instant, zone: ZoneId): Option[Instant] =
      Iterator
        .iterate(after.atZone(zone).toLocalDate.minusDays(1))(_.plusDays(1))
        .take(searchDays)
        .flatMap(day => Solar.at(event, day, place))
        .find(_.isAfter(after))
  }

  /** Due at the minutes, hours and days the fields name, in a stated zone. */
  final case class Cron(
    minutes: Set[Int],
    hours: Set[Int],
    daysOfMonth: Set[Int],
    months: Set[Int],
    daysOfWeek: Set[Int],
  ) extends Schedule {

    private val searchDays = 366 * 4

    /** Candidates are local moments: a named time happens once a day at most. */
    def next(after: Instant, zone: ZoneId): Option[Instant] = {
      val from = after.atZone(zone).toLocalDate
      val times = for {
        hour <- hours.toList.sorted
        minute <- minutes.toList.sorted
      } yield (hour, minute)
      Iterator
        .iterate(from)(_.plusDays(1))
        .take(searchDays)
        .filter(dueOn)
        .flatMap(day => times.iterator.map { case (hour, minute) => day.atTime(hour, minute) })
        .flatMap(local => moment(local, zone))
        .find(_.isAfter(after))
    }

    /** A local moment that does not exist has no instant; an ambiguous one
      * takes the earlier of its two, so a named time fires once. */
    private def moment(local: LocalDateTime, zone: ZoneId): Option[Instant] =
      zone.getRules.getValidOffsets(local).asScala.headOption.map(local.toInstant)

    /** Whether this moment is one the fields name. */
    def due(at: ZonedDateTime): Boolean =
      minutes.contains(at.getMinute) && hours.contains(at.getHour) && dueOn(at.toLocalDate)

    /** Whether this day is one the month and day fields name. */
    def dueOn(day: LocalDate): Boolean = {
      val dayOfWeek = day.getDayOfWeek.getValue % 7
      val weekNamed = daysOfWeek != Cron.everyDayOfWeek
      val monthNamed = daysOfMonth != Cron.everyDayOfMonth
      val byWeek = daysOfWeek.contains(dayOfWeek)
      val byMonth = daysOfMonth.contains(day.getDayOfMonth)
      months.contains(day.getMonthValue) && ((weekNamed, monthNamed) match {
        case (false, false) => true
        case (true, false) => byWeek
        case (false, true) => byMonth
        case (true, true) => byWeek || byMonth
      })
    }
  }

  object Cron {

    private[jobs] val everyDayOfWeek: Set[Int] = List.range(0, 7).toSet
    private[jobs] val everyDayOfMonth: Set[Int] = List.range(1, 32).toSet

    /** Reads the five fields of a crontab expression as a parse. */
    def parse(expression: String): Either[ScheduleError, Cron] =
      expression.trim.split("\\s+", -1).toList match {
        case minute :: hour :: dayOfMonth :: month :: dayOfWeek :: Nil =>
          parse(minute, hour, dayOfMonth, month, dayOfWeek)
        case _ => Left(ScheduleError("a crontab expression has five fields"))
      }

    def parse(
      minute: String,
      hour: String,
      dayOfMonth: String,
      month: String,
      dayOfWeek: String,
    ): Either[ScheduleError, Cron] =
      for {
        minutes <- CronField.minute(minute)
        hours <- CronField.hour(hour)
        days <- CronField.dayOfMonth(dayOfMonth)
        months <- CronField.month(month)
        weekdays <- CronField.dayOfWeek(dayOfWeek)
      } yield Cron(minutes, hours, days, months, weekdays.map(_ % 7))

    /** Due once an hour, on the minute named. */
    def hourly(minute: Int): Cron =
      Cron(Set(minute), List.range(0, 24).toSet, everyDayOfMonth, List.range(1, 13).toSet, everyDayOfWeek)

    /** Due once a day, at the hour and minute named. */
    def daily(hour: Int, minute: Int): Cron =
      Cron(Set(minute), Set(hour), everyDayOfMonth, List.range(1, 13).toSet, everyDayOfWeek)
  }
}
