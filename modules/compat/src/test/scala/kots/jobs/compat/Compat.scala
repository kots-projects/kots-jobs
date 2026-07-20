package kots.jobs.compat

import cats.effect.IO
import cats.syntax.all._
import io.circe.parser
import kots.messaging.{Consumer, Envelope}

import scala.concurrent.duration.FiniteDuration

/** What both cases here need: a bounded wait, and one task to run. */
object Compat {

  /** Polls against a deadline rather than sleeping (R-25). */
  def receiveWithin(
    consumer: Consumer[IO, Array[Byte]],
    within: FiniteDuration,
  ): IO[Option[Envelope[Array[Byte]]]] =
    IO.monotonic.flatMap { started =>
      def loop: IO[Option[Envelope[Array[Byte]]]] =
        consumer.receive.flatMap {
          case Some(delivery) => delivery.ack.as(Some(delivery.envelope))
          case None =>
            IO.monotonic.flatMap(now =>
              if (now - started >= within) IO.pure(None)
              else IO.sleep(scala.concurrent.duration.DurationInt(50).millis) *> loop
            )
        }
      loop
    }

  /** The task both implementations agree exists: it adds its arguments. */
  def sum(args: String): Int =
    parser
      .parse(args)
      .toOption
      .flatMap(_.asArray)
      .map(_.flatMap(_.asNumber).flatMap(_.toInt).sum)
      .getOrElse(0)
}
