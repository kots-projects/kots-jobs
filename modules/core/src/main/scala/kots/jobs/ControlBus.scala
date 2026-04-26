package kots.jobs

import cats.effect.kernel.{Resource, Temporal}
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging.{Broker, ConsumerSettings, Delivery, Message}

import scala.concurrent.duration._

/** What a worker answered, or that it did not answer at all. */
final case class Answer(worker: String, reply: Option[Reply])

/** Sends commands to the workers that are present and gathers their answers. */
final class ControlBus[F[_]] private (
  broker: Broker[F, Array[Byte]],
  roster: Roster[F],
  replies: Cache[F, String, Reply],
  ids: JobIds[F],
)(implicit F: Temporal[F]) {

  /** Sends to one worker and does not wait. */
  def tell(worker: String, command: Command): F[Boolean] =
    roster.of(worker).flatMap {
      case None => F.pure(false)
      case Some(presence) => publish(presence, command, None).as(true)
    }

  /** Sends to everyone present and waits as long as it said it would. */
  def ask(
    workers: List[String],
    command: Command,
    within: FiniteDuration,
  ): F[List[Answer]] =
    for {
      request <- ids.next
      present <- roster.present(workers)
      _ <- present.traverse_(publish(_, command, Some(request)))
      answers <- gather(request, present.map(_.worker), within)
    } yield answers

  private def publish(
    presence: Presence,
    command: Command,
    request: Option[JobId],
  ): F[Unit] =
    broker.producer(presence.control).use { producer =>
      val message = Message(
        ControlCodec.command.encode(command),
        request.fold(Map.empty[String, String])(id => Map(ControlBus.requestHeader -> id.value)),
        None,
      )
      producer.send(message).void
    }

  /** Polls for each worker's answer until the deadline it was given. */
  private def gather(
    request: JobId,
    workers: List[String],
    within: FiniteDuration,
  ): F[List[Answer]] =
    F.monotonic.flatMap { started =>
      def loop: F[List[Answer]] =
        workers
          .traverse(worker => replies.get(ControlBus.key(request, worker)).map(Answer(worker, _)))
          .flatMap { answers =>
            if (answers.forall(_.reply.isDefined)) F.pure(answers)
            else
              F.monotonic.flatMap(now =>
                if (now - started >= within) F.pure(answers)
                else F.sleep(ControlBus.pollEvery) *> loop
              )
          }
      loop
    }
}

object ControlBus {

  private[jobs] val requestHeader = "control-request"
  private[jobs] val pollEvery = 10.millis
  private[jobs] val answerWithin = 30.seconds

  private[jobs] def key(request: JobId, worker: String): String =
    s"${request.value}:$worker"

  def apply[F[_]: Temporal](
    broker: Broker[F, Array[Byte]],
    roster: Roster[F],
    replies: Cache[F, String, Reply],
    ids: JobIds[F],
  ): ControlBus[F] = new ControlBus(broker, roster, replies, ids)
}

/** A worker's end of the control channel. */
final class ControlDesk[F[_]] private (
  worker: String,
  broker: Broker[F, Array[Byte]],
  replies: Cache[F, String, Reply],
  adjustable: Adjustable[F],
  state: WorkerState[F],
  registry: Registry[F],
  results: Cache[F, JobId, JobRecord],
  revocations: Option[Revocations[F]],
  control: kots.messaging.Destination,
)(implicit F: Temporal[F]) {

  /** Answers one command if one has arrived. */
  def step: F[Option[Command]] =
    broker.consumer(control, ConsumerSettings.default).use { consumer =>
      consumer.receive.flatMap(_.flatTraverse(handle))
    }

  /** Answers commands until released; one being answered is finished. */
  def serve: Resource[F, Unit] =
    Resource
      .make(
        F.start(
          broker
            .consumer(control, ConsumerSettings.default)
            .use(consumer =>
              F.uncancelable(poll =>
                poll(consumer.receive).flatMap {
                  case Some(delivery) => F.timeoutTo(handle(delivery).void, ControlBus.answerWithin, F.unit)
                  case None => poll(F.sleep(ControlBus.pollEvery))
                }
              ).foreverM[Unit]
            )
        )
      )(_.cancel)
      .void

  private def handle(delivery: Delivery[F, Array[Byte]]): F[Option[Command]] =
    ControlCodec.command.decode(delivery.envelope.message.payload) match {
      case Left(_) => delivery.deadLetter.as(None)
      case Right(command) =>
        for {
          answer <- apply(command)
          _ <- delivery.envelope.message.headers
            .get(ControlBus.requestHeader)
            .traverse_(request =>
              replies.put(ControlBus.key(JobId(request), worker), answer)
            )
          _ <- delivery.ack
        } yield Some(command)
    }

  /** Does what the command asks and says what came of it. */
  def apply(command: Command): F[Reply] =
    command match {
      case Command.Ping => F.pure(Reply.Ok)
      case Command.Shutdown => adjustable.stop.as(Reply.Ok)
      case Command.PoolResize(fibers) => adjustable.resize(fibers).as(Reply.Ok)
      case Command.RateLimit(task, rate) => adjustable.rateLimit(task, rate).as(Reply.Ok)
      case Command.TimeLimit(task, soft, hard) =>
        adjustable.timeLimit(task, soft, hard).as(Reply.Ok)
      case Command.Events(enabled) => adjustable.enableEvents(enabled).as(Reply.Ok)
      case Command.Revoke(id, terminate) =>
        revocations match {
          case None => F.pure(Reply.Refused("this worker holds no revocations"))
          case Some(held) =>
            held.revoke(id, terminate) *>
              (if (terminate) state.terminate(id).void else F.unit).as(Reply.Ok)
        }
      case Command.Active => state.active.map(Reply.Jobs)
      case Command.Reserved => state.reserved.map(Reply.Jobs)
      case Command.Scheduled => state.scheduled.map(Reply.Jobs)
      case Command.Registered => F.pure(Reply.Names(registry.names.map(_.value).toList.sorted))
      case Command.Stats =>
        adjustable.poolSize.flatMap(state.stats).map(Reply.Report)
      case Command.QueryJob(id) =>
        Results.read(results, id).map(held => Reply.Where(held.map(_.state)))
    }
}

object ControlDesk {

  def apply[F[_]: Temporal](
    worker: String,
    broker: Broker[F, Array[Byte]],
    replies: Cache[F, String, Reply],
    adjustable: Adjustable[F],
    state: WorkerState[F],
    registry: Registry[F],
    results: Cache[F, JobId, JobRecord],
    revocations: Option[Revocations[F]],
    control: kots.messaging.Destination,
  ): ControlDesk[F] =
    new ControlDesk(
      worker,
      broker,
      replies,
      adjustable,
      state,
      registry,
      results,
      revocations,
      control,
    )
}
