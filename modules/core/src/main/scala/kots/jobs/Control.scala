package kots.jobs

import kots.messaging.{Codec, CodecError}

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64
import scala.concurrent.duration._

/** What one worker is asked to do or to say. */
sealed trait Command

object Command {
  case object Ping extends Command
  case object Shutdown extends Command
  final case class PoolResize(fibers: Int) extends Command
  final case class RateLimit(task: TaskName, perSecond: Option[Double]) extends Command
  final case class TimeLimit(
    task: TaskName,
    soft: Option[FiniteDuration],
    hard: Option[FiniteDuration],
  ) extends Command
  final case class Revoke(id: JobId, terminate: Boolean) extends Command
  final case class Events(enabled: Boolean) extends Command
  case object Active extends Command
  case object Reserved extends Command
  case object Scheduled extends Command
  case object Registered extends Command
  case object Stats extends Command
  final case class QueryJob(id: JobId) extends Command
}

/** What a worker answers. */
sealed trait Reply

object Reply {
  case object Ok extends Reply
  final case class Jobs(jobs: List[RunningJob]) extends Reply
  final case class Names(names: List[String]) extends Reply
  final case class Counts(counts: WorkerCounts) extends Reply
  final case class Report(stats: WorkerStats) extends Reply
  final case class Where(state: Option[JobState]) extends Reply
  final case class Refused(reason: String) extends Reply
}

/** Reading and writing commands and answers as text. */
object ControlCodec {

  private val encoder = Base64.getEncoder
  private val decoder = Base64.getDecoder

  private def field(value: String): String = encoder.encodeToString(value.getBytes(UTF_8))

  private def read(value: String): Option[String] =
    try Some(new String(decoder.decode(value), UTF_8))
    catch { case _: IllegalArgumentException => None }

  def writeCommand(command: Command): String =
    command match {
      case Command.Ping => "ping"
      case Command.Shutdown => "shutdown"
      case Command.PoolResize(n) => s"pool:$n"
      case Command.RateLimit(task, rate) =>
        s"rate:${field(task.value)}:${rate.fold("")(_.toString)}"
      case Command.TimeLimit(task, soft, hard) =>
        s"limit:${field(task.value)}:${soft.fold("")(_.toMillis.toString)}:${hard.fold("")(_.toMillis.toString)}"
      case Command.Revoke(id, terminate) => s"revoke:${field(id.value)}:$terminate"
      case Command.Events(enabled) => s"events:$enabled"
      case Command.Active => "active"
      case Command.Reserved => "reserved"
      case Command.Scheduled => "scheduled"
      case Command.Registered => "registered"
      case Command.Stats => "stats"
      case Command.QueryJob(id) => s"query:${field(id.value)}"
    }

  def readCommand(text: String): Option[Command] =
    text.split(":", -1).toList match {
      case "ping" :: Nil => Some(Command.Ping)
      case "shutdown" :: Nil => Some(Command.Shutdown)
      case "active" :: Nil => Some(Command.Active)
      case "reserved" :: Nil => Some(Command.Reserved)
      case "scheduled" :: Nil => Some(Command.Scheduled)
      case "registered" :: Nil => Some(Command.Registered)
      case "stats" :: Nil => Some(Command.Stats)
      case "pool" :: n :: Nil => n.toIntOption.map(Command.PoolResize)
      case "events" :: flag :: Nil => flag.toBooleanOption.map(Command.Events)
      case "query" :: id :: Nil => read(id).map(value => Command.QueryJob(JobId(value)))
      case "revoke" :: id :: terminate :: Nil =>
        for {
          value <- read(id)
          stop <- terminate.toBooleanOption
        } yield Command.Revoke(JobId(value), stop)
      case "rate" :: task :: rate :: Nil =>
        read(task).map(name =>
          Command.RateLimit(TaskName(name), if (rate.isEmpty) None else rate.toDoubleOption)
        )
      case "limit" :: task :: soft :: hard :: Nil =>
        read(task).map(name =>
          Command.TimeLimit(
            TaskName(name),
            soft.toLongOption.filter(_ > 0).map(_.millis),
            hard.toLongOption.filter(_ > 0).map(_.millis),
          )
        )
      case _ => None
    }

  val command: Codec[Command] =
    new Codec[Command] {
      def encode(value: Command): Array[Byte] = writeCommand(value).getBytes(UTF_8)
      def decode(bytes: Array[Byte]): Either[CodecError, Command] =
        readCommand(new String(bytes, UTF_8)).toRight(CodecError("not a command"))
    }
}
