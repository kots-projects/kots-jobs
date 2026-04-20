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

  val pair: Codec[(Int, Int)] =
    new Codec[(Int, Int)] {
      def encode(value: (Int, Int)): Array[Byte] = text.encode(s"${value._1},${value._2}")

      def decode(bytes: Array[Byte]): Either[CodecError, (Int, Int)] =
        text.decode(bytes).flatMap(_.split(",", -1).toList match {
          case left :: right :: Nil =>
            (left.toIntOption, right.toIntOption) match {
              case (Some(a), Some(b)) => Right((a, b))
              case _ => Left(CodecError("not a pair of ints"))
            }
          case _ => Left(CodecError("not a pair"))
        })
    }

  val longs: Codec[Long] =
    new Codec[Long] {
      def encode(value: Long): Array[Byte] = text.encode(value.toString)
      def decode(bytes: Array[Byte]): Either[CodecError, Long] =
        text.decode(bytes).flatMap(_.toLongOption.toRight(CodecError("not a base-10 long")))
    }
}
