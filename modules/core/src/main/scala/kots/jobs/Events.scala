package kots.jobs

import cats.{Applicative, Monoid}
import cats.effect.kernel.Ref
import cats.syntax.all._
import kots.messaging.{Codec, CodecError, Message, Producer}

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.Base64

/** Something worth telling a monitor about. Never carries a payload. */
sealed trait JobEvent {
  def at: Instant
}

object JobEvent {
  final case class Sent(id: JobId, task: TaskName, at: Instant) extends JobEvent
  final case class Received(id: JobId, task: TaskName, worker: String, at: Instant) extends JobEvent
  final case class Started(id: JobId, task: TaskName, worker: String, at: Instant) extends JobEvent
  final case class Succeeded(id: JobId, task: TaskName, worker: String, at: Instant, millis: Long)
    extends JobEvent
  final case class Failed(id: JobId, task: TaskName, worker: String, at: Instant, kind: String)
    extends JobEvent
  final case class Retried(id: JobId, task: TaskName, worker: String, at: Instant, attempt: Int)
    extends JobEvent
  final case class Revoked(id: JobId, task: TaskName, worker: String, at: Instant) extends JobEvent
  final case class Rejected(id: JobId, task: TaskName, worker: String, at: Instant, kind: String)
    extends JobEvent
  final case class WorkerOnline(worker: String, at: Instant) extends JobEvent
  final case class WorkerHeartbeat(worker: String, at: Instant) extends JobEvent
  final case class WorkerOffline(worker: String, at: Instant) extends JobEvent

  /** A worker could not take a job; the kind names the error, not its text. */
  final case class WorkerFault(worker: String, at: Instant, kind: String) extends JobEvent
}

/** Where events go. Doing nothing with them is the default. */
trait Events[F[_]] {
  def emit(event: JobEvent): F[Unit]
}

object Events {

  def noop[F[_]](implicit F: Applicative[F]): Events[F] =
    new Events[F] {
      def emit(event: JobEvent): F[Unit] = F.unit
    }

  /** Keeps what it is told, for a test or a small monitor in one process. */
  def held[F[_]](ref: Ref[F, List[JobEvent]]): Events[F] =
    new Events[F] {
      def emit(event: JobEvent): F[Unit] = ref.update(_ :+ event)
    }

  /** Publishes events to a destination a monitor reads. */
  def publishing[F[_]](producer: Producer[F, Array[Byte]])(implicit F: cats.Functor[F]): Events[F] =
    new Events[F] {
      def emit(event: JobEvent): F[Unit] =
        F.void(producer.send(Message.of(EventCodec.event.encode(event))))
    }

  /** Both, so a worker can keep its own record and tell the cluster too. */
  def both[F[_]](first: Events[F], second: Events[F])(implicit F: Applicative[F]): Events[F] =
    new Events[F] {
      def emit(event: JobEvent): F[Unit] = first.emit(event) *> second.emit(event)
    }

  /** Sinks combine in order; the sink that does nothing is the identity. */
  implicit def monoid[F[_]: Applicative]: Monoid[Events[F]] =
    new Monoid[Events[F]] {
      val empty: Events[F] = noop[F]
      def combine(first: Events[F], second: Events[F]): Events[F] = both(first, second)
    }
}

/** Reading and writing events as text, carrying no payload contents. */
object EventCodec {

  private val encoder = Base64.getEncoder
  private val decoder = Base64.getDecoder

  private def field(value: String): String = encoder.encodeToString(value.getBytes(UTF_8))

  private def read(value: String): Option[String] =
    try Some(new String(decoder.decode(value), UTF_8))
    catch { case _: IllegalArgumentException => None }

  def write(event: JobEvent): String = {
    val when = event.at.toEpochMilli.toString
    event match {
      case e: JobEvent.Sent => s"sent:$when:${field(e.id.value)}:${field(e.task.value)}::"
      case e: JobEvent.Received =>
        s"received:$when:${field(e.id.value)}:${field(e.task.value)}:${field(e.worker)}:"
      case e: JobEvent.Started =>
        s"started:$when:${field(e.id.value)}:${field(e.task.value)}:${field(e.worker)}:"
      case e: JobEvent.Succeeded =>
        s"succeeded:$when:${field(e.id.value)}:${field(e.task.value)}:${field(e.worker)}:${e.millis}"
      case e: JobEvent.Failed =>
        s"failed:$when:${field(e.id.value)}:${field(e.task.value)}:${field(e.worker)}:${field(e.kind)}"
      case e: JobEvent.Retried =>
        s"retried:$when:${field(e.id.value)}:${field(e.task.value)}:${field(e.worker)}:${e.attempt}"
      case e: JobEvent.Revoked =>
        s"revoked:$when:${field(e.id.value)}:${field(e.task.value)}:${field(e.worker)}:"
      case e: JobEvent.Rejected =>
        s"rejected:$when:${field(e.id.value)}:${field(e.task.value)}:${field(e.worker)}:${field(e.kind)}"
      case e: JobEvent.WorkerOnline => s"online:$when:::${field(e.worker)}:"
      case e: JobEvent.WorkerHeartbeat => s"heartbeat:$when:::${field(e.worker)}:"
      case e: JobEvent.WorkerOffline => s"offline:$when:::${field(e.worker)}:"
      case e: JobEvent.WorkerFault => s"fault:$when:::${field(e.worker)}:${field(e.kind)}"
    }
  }

  def parse(text: String): Option[JobEvent] =
    text.split(":", -1).toList match {
      case kind :: when :: id :: task :: worker :: extra :: Nil =>
        when.toLongOption.map(Instant.ofEpochMilli).flatMap { at =>
          def job = read(id).map(JobId(_))
          def named = read(task).map(TaskName(_))
          def who = read(worker)
          kind match {
            case "sent" => (job, named).mapN(JobEvent.Sent(_, _, at))
            case "received" => (job, named, who).mapN(JobEvent.Received(_, _, _, at))
            case "started" => (job, named, who).mapN(JobEvent.Started(_, _, _, at))
            case "succeeded" =>
              (job, named, who, extra.toLongOption).mapN(JobEvent.Succeeded(_, _, _, at, _))
            case "failed" => (job, named, who, read(extra)).mapN(JobEvent.Failed(_, _, _, at, _))
            case "retried" =>
              (job, named, who, extra.toIntOption).mapN(JobEvent.Retried(_, _, _, at, _))
            case "revoked" => (job, named, who).mapN(JobEvent.Revoked(_, _, _, at))
            case "rejected" => (job, named, who, read(extra)).mapN(JobEvent.Rejected(_, _, _, at, _))
            case "online" => who.map(JobEvent.WorkerOnline(_, at))
            case "heartbeat" => who.map(JobEvent.WorkerHeartbeat(_, at))
            case "offline" => who.map(JobEvent.WorkerOffline(_, at))
            case "fault" => (who, read(extra)).mapN(JobEvent.WorkerFault(_, at, _))
            case _ => None
          }
        }
      case _ => None
    }

  val event: Codec[JobEvent] =
    new Codec[JobEvent] {
      def encode(value: JobEvent): Array[Byte] = write(value).getBytes(UTF_8)
      def decode(bytes: Array[Byte]): Either[CodecError, JobEvent] =
        parse(new String(bytes, UTF_8)).toRight(CodecError("not an event"))
    }
}
