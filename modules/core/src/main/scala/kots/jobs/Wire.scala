package kots.jobs

import kots.messaging.{Codec, CodecError}

import java.nio.charset.StandardCharsets.UTF_8

/** What an error callback is handed when the job it watched failed. */
object Wire {

  private val separator = "\u001f"

  val jobError: Codec[JobError] =
    new Codec[JobError] {
      def encode(value: JobError): Array[Byte] =
        s"${value.kind}$separator${value.description}".getBytes(UTF_8)

      def decode(bytes: Array[Byte]): Either[CodecError, JobError] =
        new String(bytes, UTF_8).split(separator, 2).toList match {
          case kind :: description :: Nil if kind.nonEmpty => Right(JobError(kind, description))
          case _ => Left(CodecError("not a failure"))
        }
    }
}
