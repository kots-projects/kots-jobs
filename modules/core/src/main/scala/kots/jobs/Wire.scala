package kots.jobs

import cats.syntax.all._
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

  /** Many results as one value, which is what a group hands its callback. */
  def listOf[A](codec: Codec[A]): Codec[List[A]] =
    new Codec[List[A]] {
      private val encoder = java.util.Base64.getEncoder
      private val decoder = java.util.Base64.getDecoder

      def encode(value: List[A]): Array[Byte] =
        value.map(one => encoder.encodeToString(codec.encode(one))).mkString(";").getBytes(UTF_8)

      def decode(bytes: Array[Byte]): Either[CodecError, List[A]] = {
        val text = new String(bytes, UTF_8)
        if (text.isEmpty) Right(Nil)
        else
          text
            .split(";", -1)
            .toList
            .traverse(part =>
              Either
                .catchOnly[IllegalArgumentException](decoder.decode(part))
                .leftMap(_ => CodecError("a result is not readable"))
                .flatMap(codec.decode)
            )
      }
    }

  /** Bytes as they stand, for a group whose members are not read here. */
  val bytes: Codec[Array[Byte]] = Codec.bytes
}
