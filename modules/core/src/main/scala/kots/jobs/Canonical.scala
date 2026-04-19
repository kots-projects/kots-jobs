package kots.jobs

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64

/** The exact bytes a seal covers: the record as it will be stored, minus the
  * seal itself, so a field beside the seal cannot be changed unnoticed. */
object Canonical {

  private val encoder = Base64.getEncoder

  def of(envelope: JobEnvelope): String = {
    val message = envelope.message
    val headers = (message.headers - JobEnvelope.sealHeader).toList
      .sortBy(_._1)
      .map { case (name, value) =>
        s"${encoder.encodeToString(name.getBytes(UTF_8))}=${encoder.encodeToString(value.getBytes(UTF_8))}"
      }
      .mkString("&")
    s"$headers.${encoder.encodeToString(message.payload)}"
  }
}
