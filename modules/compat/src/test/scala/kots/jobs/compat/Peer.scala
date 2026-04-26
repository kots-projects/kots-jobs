package kots.jobs.compat

import java.io.File

/** Where the independent implementation is, and whether it is there. */
object Peer {

  /** The dependency resolves from Maven, so the jar is wherever the
    * classloader loaded the peer's protocol from. */
  val jar: Option[File] =
    try {
      val source = Class
        .forName("io.celery4j.protocol.ProtocolV2")
        .getProtectionDomain
        .getCodeSource
      Option(source).map(s => new File(s.getLocation.toURI))
    } catch { case _: ClassNotFoundException => None }

  def present: Boolean =
    try {
      Class.forName("io.celery4j.protocol.ProtocolV2")
      true
    } catch { case _: ClassNotFoundException => false }

  /** One implementation's message seen as the other's, through the peer's
    * own codec rather than through either side's assumptions. */
  /** The peer holds a message's body as base64 text, which is how the
    * envelope form of this format carries it. On a broker it is raw bytes. */
  def asPeerMessage(
    message: kots.messaging.Message[Array[Byte]]
  ): io.celery4j.protocol.Message = {
    import scala.jdk.CollectionConverters._
    new io.celery4j.protocol.Message(
      new io.celery4j.protocol.MessageProperties(
        java.util.Map.of[String, Object](
          "content-type",
          "application/json",
          "content-encoding",
          "utf-8",
        )
      ),
      new io.celery4j.protocol.MessageHeaders(
        message.headers.map { case (name, value) => name -> (value: Object) }.asJava
      ),
      java.util.Base64.getEncoder.encodeToString(message.payload),
    )
  }

  /** The peer's message as it would arrive on this side of a broker. */
  def asEnvelope(
    message: io.celery4j.protocol.Message
  ): kots.messaging.Envelope[Array[Byte]] = {
    import io.circe.parser
    val encoded = new io.celery4j.protocol.JsonMessageCodec().encode(message)
    val json = parser
      .parse(new String(encoded, java.nio.charset.StandardCharsets.UTF_8))
      .getOrElse(throw new IllegalStateException("the peer wrote something that is not json"))
    val cursor = json.hcursor
    val headers = cursor
      .downField("headers")
      .as[Map[String, io.circe.Json]]
      .getOrElse(Map.empty)
      .collect { case (name, value) if !value.isNull => name -> value.asString.getOrElse(value.noSpaces) }
    val body = cursor.get[String]("body").getOrElse("")
    kots.messaging.Envelope(
      kots.messaging.MessageId("peer"),
      kots.messaging.Message(
        java.util.Base64.getDecoder.decode(body),
        headers,
        None,
      ),
      1,
      redelivered = false,
    )
  }
}
