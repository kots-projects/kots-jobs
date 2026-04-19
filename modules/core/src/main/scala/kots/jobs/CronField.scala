package kots.jobs

/** Why a schedule written as text is not a schedule. */
final case class ScheduleError(description: String) extends RuntimeException(description)

/** One field of a crontab expression, expanded to the values it names. */
private[jobs] object CronField {

  private val days = List("sun", "mon", "tue", "wed", "thu", "fri", "sat").zipWithIndex.toMap

  private val months =
    List("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec")
      .zipWithIndex
      .map { case (name, index) => name -> (index + 1) }
      .toMap

  /** Expands one field: groups of expressions, each a star or a range, stepped. */
  def parse(spec: String, min: Int, max: Int, names: Map[String, Int]): Either[ScheduleError, Set[Int]] =
    spec.split(",", -1).toList match {
      case Nil => Left(ScheduleError("an empty field"))
      case parts =>
        parts.foldLeft[Either[ScheduleError, Set[Int]]](Right(Set.empty)) { (acc, part) =>
          for {
            gathered <- acc
            expanded <- expression(part, min, max, names)
          } yield gathered ++ expanded
        }
    }

  def minute(spec: String): Either[ScheduleError, Set[Int]] = parse(spec, 0, 60, Map.empty)
  def hour(spec: String): Either[ScheduleError, Set[Int]] = parse(spec, 0, 24, Map.empty)
  def dayOfMonth(spec: String): Either[ScheduleError, Set[Int]] = parse(spec, 1, 31, Map.empty)
  def month(spec: String): Either[ScheduleError, Set[Int]] = parse(spec, 1, 12, months)
  def dayOfWeek(spec: String): Either[ScheduleError, Set[Int]] = parse(spec, 0, 7, days)

  private def expression(
    part: String,
    min: Int,
    max: Int,
    names: Map[String, Int],
  ): Either[ScheduleError, List[Int]] =
    if (part.isEmpty) Left(ScheduleError("an empty part"))
    else
      part.split("/", -1).toList match {
        case body :: Nil => range(body, min, max, names)
        case body :: step :: Nil =>
          for {
            by <- step.toIntOption.filter(_ > 0).toRight(ScheduleError("an empty filter"))
            values <- range(body, min, max, names)
          } yield values.zipWithIndex.collect { case (value, at) if at % by == 0 => value }
        case _ => Left(ScheduleError("more than one filter"))
      }

  private def range(
    body: String,
    min: Int,
    max: Int,
    names: Map[String, Int],
  ): Either[ScheduleError, List[Int]] =
    if (body == "*") Right(List.range(min, max + min))
    else
      body.split("-", -1).toList match {
        case one :: Nil => number(one, min, max, names).map(List(_))
        case from :: to :: Nil =>
          for {
            first <- number(from, min, max, names)
            last <- number(to, min, max, names)
          } yield
            if (last < first) List.range(first, min + max) ++ List.range(min, last + 1)
            else List.range(first, last + 1)
        case _ => Left(ScheduleError("more than one range"))
      }

  private def number(
    token: String,
    min: Int,
    max: Int,
    names: Map[String, Int],
  ): Either[ScheduleError, Int] = {
    val read =
      if (token.startsWith("-")) None
      else
        token.toIntOption.orElse(names.get(token.take(3).toLowerCase)).orElse(
          if (token.isEmpty) None else None
        )
    read match {
      case None => Left(ScheduleError(s"not a value this field takes"))
      case Some(value) if value < min => Left(ScheduleError(s"below this field's first value"))
      case Some(value) if value > min + max - 1 => Left(ScheduleError("above this field's last value"))
      case Some(value) => Right(value)
    }
  }
}
