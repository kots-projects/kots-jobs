package kots.jobs

import kots.cache.{Codec, CodecError}

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.Base64

/** Text codecs for what a store outside this process has to hold. */
object JobCodecs {

  private val encoder = Base64.getEncoder
  private val decoder = Base64.getDecoder

  val jobId: Codec[JobId] =
    new Codec[JobId] {
      def encode(value: JobId): String = value.value
      def decode(text: String): Either[CodecError, JobId] =
        if (text.isEmpty) Left(CodecError("an empty job identity")) else Right(JobId(text))
    }

  val stamp: Codec[Stamp] =
    new Codec[Stamp] {
      def encode(value: Stamp): String = join(List(value.name, value.value))
      def decode(text: String): Either[CodecError, Stamp] =
        split(text, 2).map(parts => Stamp(parts.head, parts(1)))
    }

  val chordId: Codec[ChordId] =
    new Codec[ChordId] {
      def encode(value: ChordId): String = value.value
      def decode(text: String): Either[CodecError, ChordId] =
        if (text.isEmpty) Left(CodecError("an empty barrier identity")) else Right(ChordId(text))
    }

  val chordState: Codec[ChordState] =
    new Codec[ChordState] {

      def encode(value: ChordState): String =
        (value.expected.toString +: value.produced.toList.sortBy(_._1).map { case (index, bytes) =>
          s"$index=${encoder.encodeToString(bytes)}"
        }).mkString("|")

      def decode(text: String): Either[CodecError, ChordState] =
        text.split("\\|", -1).toList match {
          case expected :: parts =>
            for {
              size <- expected.toIntOption.toRight(CodecError("not a group size"))
              produced <- parts.filter(_.nonEmpty).foldRight[Either[CodecError, List[(Int, Array[Byte])]]](Right(Nil)) {
                (part, acc) =>
                  for {
                    rest <- acc
                    split <- part.split("=", 2).toList match {
                      case index :: encoded :: Nil =>
                        for {
                          at <- index.toIntOption.toRight(CodecError("not a member index"))
                          bytes <- bytesOf(encoded).flatMap(
                            _.toRight(CodecError("a member produced nothing"))
                          )
                        } yield (at, bytes)
                      case _ => Left(CodecError("not a member"))
                    }
                  } yield split :: rest
              }
            } yield ChordState(size, produced.toMap)
          case _ => Left(CodecError("not a barrier"))
        }
    }

  val entryName: Codec[String] =
    new Codec[String] {
      def encode(value: String): String = value
      def decode(text: String): Either[CodecError, String] =
        if (text.isEmpty) Left(CodecError("an empty entry name")) else Right(text)
    }

  val lastRun: Codec[LastRun] =
    new Codec[LastRun] {
      def encode(value: LastRun): String = s"${value.at.toEpochMilli}|${value.dueAt.toEpochMilli}"
      def decode(text: String): Either[CodecError, LastRun] =
        text.split("\\|", -1).toList match {
          case at :: dueAt :: Nil =>
            for {
              ran <- at.toLongOption.toRight(CodecError("not a moment"))
              due <- dueAt.toLongOption.toRight(CodecError("not a moment"))
            } yield LastRun(Instant.ofEpochMilli(ran), Instant.ofEpochMilli(due))
          case _ => Left(CodecError("not a last run"))
        }
    }

  val lease: Codec[Lease] =
    new Codec[Lease] {
      def encode(value: Lease): String =
        s"${encoder.encodeToString(value.holder.getBytes(UTF_8))}|${value.until.toEpochMilli}"
      def decode(text: String): Either[CodecError, Lease] =
        text.split("\\|", -1).toList match {
          case holder :: until :: Nil =>
            for {
              who <- textOf(holder).filter(_.nonEmpty).toRight(CodecError("no holder"))
              when <- until.toLongOption.toRight(CodecError("not a moment"))
            } yield Lease(who, Instant.ofEpochMilli(when))
          case _ => Left(CodecError("not a lease"))
        }
    }

  val revocation: Codec[Revocation] =
    new Codec[Revocation] {
      def encode(value: Revocation): String = value.terminate.toString
      def decode(text: String): Either[CodecError, Revocation] =
        text match {
          case "true" => Right(Revocation(terminate = true))
          case "false" => Right(Revocation(terminate = false))
          case _ => Left(CodecError("not a revocation"))
        }
    }

  val jobRecord: Codec[JobRecord] =
    new Codec[JobRecord] {

      def encode(value: JobRecord): String =
        join(
          List(
            value.id.value,
            value.task.value,
            value.state.name,
            value.attempt.toString,
            value.result.fold("")(bytes => encoder.encodeToString(bytes)),
            value.error.fold("")(_.kind),
            value.error.fold("")(_.description),
            value.error.flatMap(_.trace).getOrElse(""),
            value.error.fold("")(_.expected.toString),
          )
        )

      def decode(text: String): Either[CodecError, JobRecord] =
        for {
          parts <- split(text, 9)
          state <- JobState.byName(parts(2)).toRight(CodecError("not a known state"))
          attempt <- parts(3).toIntOption.toRight(CodecError("not an attempt number"))
          result <- bytesOf(parts(4))
        } yield JobRecord(
          JobId(parts.head),
          TaskName(parts(1)),
          state,
          attempt,
          result,
          if (parts(5).isEmpty) None
          else
            Some(
              JobError(
                parts(5),
                parts(6),
                Some(parts(7)).filter(_.nonEmpty),
                parts(8) == "true",
              )
            ),
        )
    }

  private def join(parts: List[String]): String =
    parts.map(part => encoder.encodeToString(part.getBytes(UTF_8))).mkString("|")

  private def split(text: String, expected: Int): Either[CodecError, List[String]] = {
    val parts = text.split("\\|", -1).toList
    if (parts.sizeIs != expected) Left(CodecError(s"expected $expected fields"))
    else
      parts.foldRight[Either[CodecError, List[String]]](Right(Nil)) { (part, acc) =>
        for {
          rest <- acc
          decoded <- textOf(part)
        } yield decoded :: rest
      }
  }

  private def textOf(part: String): Either[CodecError, String] =
    try Right(new String(decoder.decode(part), UTF_8))
    catch { case _: IllegalArgumentException => Left(CodecError("a field is not readable")) }

  private implicit class EitherFilter(private val self: Either[CodecError, String]) {
    def filter(predicate: String => Boolean): Option[String] = self.toOption.filter(predicate)
  }

  private def bytesOf(text: String): Either[CodecError, Option[Array[Byte]]] =
    if (text.isEmpty) Right(None)
    else
      try Right(Some(decoder.decode(text)))
      catch { case _: IllegalArgumentException => Left(CodecError("a result is not readable")) }
}
