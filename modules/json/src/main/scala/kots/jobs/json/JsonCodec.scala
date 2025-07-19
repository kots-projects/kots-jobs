package kots.jobs.json

import io.circe.{Decoder, Encoder, parser}
import kots.jobs.{ContentType, Task, TaskName}
import kots.messaging.{Codec, CodecError}

import java.nio.charset.StandardCharsets.UTF_8

/** Arguments and results as JSON, which is the reference's own default form.
  * Decoding is a parse: a document this task will not read fails here and
  * the job is parked rather than run. */
object JsonCodec {

  val contentType: ContentType = ContentType("application/json")

  def apply[A](implicit encoder: Encoder[A], decoder: Decoder[A]): Codec[A] =
    new Codec[A] {

      def encode(value: A): Array[Byte] = encoder(value).noSpaces.getBytes(UTF_8)

      def decode(bytes: Array[Byte]): Either[CodecError, A] =
        parser
          .parse(new String(bytes, UTF_8))
          .left
          .map(_ => CodecError("not a json document"))
          .flatMap(
            decoder
              .decodeJson(_)
              .left
              .map(failure => CodecError(s"not the shape this task reads: ${failure.message}"))
          )
    }

  /** A task that reads and writes JSON, named and ready to register. */
  def task[F[_], A, B](
    taskName: TaskName
  )(effect: A => F[B])(implicit
    encodeA: Encoder[A],
    decodeA: Decoder[A],
    encodeB: Encoder[B],
    decodeB: Decoder[B],
  ): Task[F, A, B] =
    new Task[F, A, B] {
      val name: TaskName = taskName
      val args: Codec[A] = JsonCodec[A]
      val result: Codec[B] = JsonCodec[B]
      override val contentType: ContentType = JsonCodec.contentType
      def run(value: A): F[B] = effect(value)
    }
}
