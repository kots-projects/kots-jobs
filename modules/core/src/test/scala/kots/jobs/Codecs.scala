package kots.jobs

import kots.messaging.{Codec, CodecError}

/** Codecs the contract's own tasks use; one of them can refuse its input. */
object Codecs {

  val text: Codec[String] = Codec.utf8

  val number: Codec[Int] =
    new Codec[Int] {
      def encode(value: Int): Array[Byte] = text.encode(value.toString)

      def decode(bytes: Array[Byte]): Either[CodecError, Int] =
        text.decode(bytes).flatMap(_.toIntOption.toRight(CodecError("not a base-10 int")))
    }
}
