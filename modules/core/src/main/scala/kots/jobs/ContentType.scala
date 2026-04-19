package kots.jobs

/** What the arguments on the wire are written in. */
final case class ContentType(value: String)

object ContentType {

  /** What a codec produces unless a task states otherwise. */
  val default: ContentType = ContentType("application/octet-stream")

  val text: ContentType = ContentType("text/plain")
  val json: ContentType = ContentType("application/json")
}
