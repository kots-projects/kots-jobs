package kots.jobs

import java.time.{Instant, LocalDate}

/** A moment of the sun's day, named as the reference names them. */
sealed abstract class SolarEvent(val name: String, private[jobs] val zenith: Option[Double])

object SolarEvent {
  case object DawnAstronomical extends SolarEvent("dawn_astronomical", Some(108.0d))
  case object DawnNautical extends SolarEvent("dawn_nautical", Some(102.0d))
  case object DawnCivil extends SolarEvent("dawn_civil", Some(96.0d))
  case object Sunrise extends SolarEvent("sunrise", Some(90.8333d))
  case object SolarNoon extends SolarEvent("solar_noon", None)
  case object Sunset extends SolarEvent("sunset", Some(90.8333d))
  case object DuskCivil extends SolarEvent("dusk_civil", Some(96.0d))
  case object DuskNautical extends SolarEvent("dusk_nautical", Some(102.0d))
  case object DuskAstronomical extends SolarEvent("dusk_astronomical", Some(108.0d))

  val all: List[SolarEvent] =
    List(
      DawnAstronomical,
      DawnNautical,
      DawnCivil,
      Sunrise,
      SolarNoon,
      Sunset,
      DuskCivil,
      DuskNautical,
      DuskAstronomical,
    )

  def byName(value: String): Option[SolarEvent] = all.find(_.name == value)

  private[jobs] def morning(event: SolarEvent): Boolean =
    event match {
      case DawnAstronomical | DawnNautical | DawnCivil | Sunrise => true
      case _ => false
    }
}

/** Where on the surface a solar schedule is read from. */
final case class Place(latitude: Double, longitude: Double)

/** The sun's position for a day and a place, by the standard approximation.
  * Accurate to about a minute; it is arithmetic, not an ephemeris. */
object Solar {

  private def radians(degrees: Double): Double = degrees * math.Pi / 180d
  private def degrees(radians: Double): Double = radians * 180d / math.Pi

  /** Minutes after midnight, in universal time, at which the event happens.
    * A day on which the event never happens has none. */
  def minutesUtc(event: SolarEvent, day: LocalDate, place: Place): Option[Double] = {
    val century = (day.toEpochDay + 2440587.5d + 0.5d - 2451545.0d) / 36525d

    val meanLongitude = wrap(280.46646d + century * (36000.76983d + century * 0.0003032d))
    val meanAnomaly = 357.52911d + century * (35999.05029d - 0.0001537d * century)
    val eccentricity = 0.016708634d - century * (0.000042037d + 0.0000001267d * century)

    val centre =
      math.sin(radians(meanAnomaly)) * (1.914602d - century * (0.004817d + 0.000014d * century)) +
        math.sin(radians(2 * meanAnomaly)) * (0.019993d - 0.000101d * century) +
        math.sin(radians(3 * meanAnomaly)) * 0.000289d

    val omega = 125.04d - 1934.136d * century
    val apparent = meanLongitude + centre - 0.00569d - 0.00478d * math.sin(radians(omega))

    val meanObliquity =
      23d + (26d + (21.448d - century * (46.815d + century * (0.00059d - century * 0.001813d))) / 60d) / 60d
    val obliquity = meanObliquity + 0.00256d * math.cos(radians(omega))

    val declination = math.asin(math.sin(radians(obliquity)) * math.sin(radians(apparent)))

    val y = math.pow(math.tan(radians(obliquity) / 2d), 2d)
    val equationOfTime =
      4d * degrees(
        y * math.sin(2 * radians(meanLongitude)) -
          2 * eccentricity * math.sin(radians(meanAnomaly)) +
          4 * eccentricity * y * math.sin(radians(meanAnomaly)) * math.cos(2 * radians(meanLongitude)) -
          0.5d * y * y * math.sin(4 * radians(meanLongitude)) -
          1.25d * eccentricity * eccentricity * math.sin(2 * radians(meanAnomaly))
      )

    val noon = 720d - 4d * place.longitude - equationOfTime

    event.zenith match {
      case None => Some(noon)
      case Some(zenith) =>
        val latitude = radians(place.latitude)
        val cosHourAngle =
          (math.cos(radians(zenith)) / (math.cos(latitude) * math.cos(declination))) -
            math.tan(latitude) * math.tan(declination)
        if (cosHourAngle < -1d || cosHourAngle > 1d) None
        else {
          val hourAngle = degrees(math.acos(cosHourAngle))
          Some(if (SolarEvent.morning(event)) noon - 4d * hourAngle else noon + 4d * hourAngle)
        }
    }
  }

  /** The moment the event happens on that day, where it happens at all. */
  def at(event: SolarEvent, day: LocalDate, place: Place): Option[Instant] =
    minutesUtc(event, day, place).map(minutes =>
      Instant.ofEpochMilli(day.toEpochDay * 86400000L + math.round(minutes * 60000d))
    )

  private def wrap(degrees: Double): Double = {
    val turned = degrees % 360d
    if (turned < 0d) turned + 360d else turned
  }
}
