package kots.jobs

import cats.effect.kernel.{Ref, Resource, Temporal}
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging._

import java.time.Instant
import scala.concurrent.duration.FiniteDuration

/** Runs the jobs a consumer hands out and records what became of them. */
final class Worker[F[_]] private (
  consumer: Consumer[F, Array[Byte]],
  registry: Registry[F],
  store: Cache[F, JobId, JobRecord],
  settings: WorkerSettings,
  republish: Option[Producer[F, Array[Byte]]],
  entropy: Entropy[F],
  revocations: Option[Revocations[F]],
  val state: Option[WorkerState[F]],
  barrier: Option[Cache[F, ChordId, ChordState]],
  val adjustable: Option[Adjustable[F]],
  events: Events[F],
  name: String,
  signer: Option[Signer[F]],
)(implicit F: Temporal[F]) {

  /** The same worker, refusing any job that does not arrive sealed. */
  def requiring(seal: Signer[F]): Worker[F] =
    new Worker(
      consumer,
      registry,
      store,
      settings,
      republish,
      entropy,
      revocations,
      state,
      barrier,
      adjustable,
      events,
      name,
      Some(seal),
    )

  /** Tells the feed, unless this worker has been told to stay quiet. */
  private def say(event: Instant => JobEvent): F[Unit] =
    adjustable.fold(F.pure(true))(_.eventsEnabled).flatMap {
      case false => F.unit
      case true => F.realTimeInstant.flatMap(now => events.emit(event(now)))
    }

  private val handling: Handling = Worker.handling

  /** Takes one job if there is one, runs it and settles it as it asked. */
  def step: F[Option[Envelope[Array[Byte]]]] =
    consumer.receive.flatMap(_.traverse(settle))

  /** Takes one job, or rests for the poll interval when there was none. */
  def next: F[Option[Envelope[Array[Byte]]]] =
    step.flatTap(taken => F.sleep(settings.pollEvery).whenA(taken.isEmpty))

  /** Takes jobs until the destination is empty. */
  def drain: F[Int] = {
    def loop(taken: Int): F[Int] =
      step.flatMap {
        case Some(_) => loop(taken + 1)
        case None => F.pure(taken)
      }
    loop(0)
  }

  /** Runs jobs until released; a release lets what is in flight finish. */
  def serve: Resource[F, Unit] =
    Resource.eval(F.deferred[Unit]).flatMap { released =>
      def loop: F[Unit] =
        released.tryGet.flatMap {
          case Some(_) => F.unit
          case None =>
            adjustable.fold(F.pure(false))(_.stopping).flatMap {
              case true => F.unit
              case false =>
                held(step).attempt.flatMap {
                  case Right(Some(_)) => loop
                  case Right(None) => rest
                  case Left(error) =>
                    say(JobEvent.WorkerFault(name, _, error.getClass.getSimpleName)).attempt *> rest
                }
            }
        }

      def rest: F[Unit] =
        F.race(released.get, F.sleep(settings.pollEvery)).flatMap(_.fold(_ => F.unit, _ => loop))

      def held[A](work: F[A]): F[A] = adjustable.fold(work)(_.within(work))

      Resource
        .make(List.fill(settings.concurrency max 1)(loop).traverse(F.start))(fibers =>
          released.complete(()) *> drain(fibers)
        )
        .void
    }

  /** Waits for what is in flight, and cancels it if it takes too long. */
  private def drain(fibers: List[cats.effect.kernel.Fiber[F, Throwable, Unit]]): F[Unit] = {
    val waiting = fibers.traverse_(_.join.void)
    settings.drainWithin.fold(waiting)(limit =>
      F.timeoutTo(waiting, limit, fibers.traverse_(_.cancel))
    )
    }

  private def settle(delivery: Delivery[F, Array[Byte]]): F[Envelope[Array[Byte]]] = {
    val late = JobEnvelope.read(delivery.envelope).fold(_ => true, _.options.acksLate)
    if (late) watched(delivery)(seen => holding(seen)(held => Semantics.settleWith(held, handling)(handle)))
    else delivery.ack *> handle(delivery.envelope).attempt.as(delivery.envelope)
  }

  /** Fails a step whose delivery the broker lost, rather than report it run. */
  private def watched(delivery: Delivery[F, Array[Byte]])(
    work: Delivery[F, Array[Byte]] => F[Envelope[Array[Byte]]]
  ): F[Envelope[Array[Byte]]] =
    delivery.lost.fold(work(delivery)) { signal =>
      Ref.of[F, Boolean](false).flatMap { gone =>
        val seen = new Delivery.Delegating[F, Array[Byte], Array[Byte]](delivery) {
          val envelope: Envelope[Array[Byte]] = delivery.envelope
          override def lost: Option[F[Unit]] = Some(signal *> gone.set(true))
        }
        work(seen).flatTap(_ =>
          gone.get.flatMap(F.raiseError[Unit](DeliveryLost(delivery.envelope.id.value)).whenA(_))
        )
      }
    }

  /** Renews the hold while the job runs. A hold that can no longer be renewed
    * cancels the job rather than letting it report work nobody will take
    * (R-33). A job that rejects on loss is settled by that rejection alone. */
  private def holding(delivery: Delivery[F, Array[Byte]])(
    work: Delivery[F, Array[Byte]] => F[Envelope[Array[Byte]]]
  ): F[Envelope[Array[Byte]]] =
    settings.lease match {
      case None => work(delivery)
      case Some(lease) =>
        val refuses = JobEnvelope
          .read(delivery.envelope)
          .fold(_ => false, _.options.rejectOnWorkerLost)
        Ref.of[F, Boolean](false).flatMap { gaveUp =>
          val guarded = new Delivery[F, Array[Byte]] {
            val envelope: Envelope[Array[Byte]] = delivery.envelope
            def ack: F[Unit] = delivery.ack
            def reject: F[Unit] = delivery.reject
            def release: F[Unit] = gaveUp.get.ifM(F.unit, delivery.release)
            def deadLetter: F[Unit] = delivery.deadLetter
            def extend(by: FiniteDuration): F[Unit] = delivery.extend(by)
            def lost: Option[F[Unit]] = delivery.lost
          }
          val renewing: F[Throwable] =
            (F.sleep(lease / 2) *> delivery.extend(lease)).foreverM[Unit].attempt.flatMap {
              outcome =>
                gaveUp.set(refuses).as(outcome.swap.getOrElse(LeaseLost(delivery.envelope.id.value)))
            }
          F.race(work(guarded), renewing).flatMap {
            case Left(envelope) => F.pure(envelope)
            case Right(_) =>
              val failure = LeaseLost(delivery.envelope.id.value)
              if (refuses) delivery.deadLetter.attempt *> F.raiseError[Envelope[Array[Byte]]](failure)
              else F.raiseError[Envelope[Array[Byte]]](failure)
          }
        }
    }

  /** Resolves one received message, runs it and records its outcome. */
  def handle(envelope: Envelope[Array[Byte]]): F[Settlement] =
    F.fromEither(JobEnvelope.read(envelope)).flatMap(job => checked(job).flatMap(run))

  /** A job whose seal does not hold is recorded rejected before it is parked. */
  private def checked(job: JobEnvelope): F[JobEnvelope] =
    signer.fold(F.pure(job))(_.verify(job)).handleErrorWith {
      case failure: JobFailure =>
        say(JobEvent.Rejected(job.id, job.task, name, _, failure.getClass.getName)) *>
          write(job, JobRecord.rejected(job.id, job.task, job.attempt, JobError.of(failure))) *>
          F.raiseError[JobEnvelope](failure)
      case other => F.raiseError[JobEnvelope](other)
    }

  private def run(job: JobEnvelope): F[Settlement] =
    F.guarantee(
      state.traverse_(_.reserve(job)) *> say(JobEvent.Received(job.id, job.task, name, _)) *> decide(job),
      state.traverse_(_.handBack(job)),
    )

  private def decide(job: JobEnvelope): F[Settlement] =
    F.realTime.flatMap { now =>
      if (job.expired(now)) revoke(job)
      else if (job.early(now)) later(job)
      else
        revocations.fold(F.pure(Option.empty[Revocation]))(_.of(job)).flatMap {
          case Some(_) => revoke(job)
          case None => attempt(job)
        }
    }

  /** A job that may not start yet is offered again at the moment it may. */
  private def later(job: JobEnvelope): F[Settlement] =
    (republish, job.options.notBefore) match {
      case (Some(producer), Some(moment)) =>
        F.realTime.flatMap(now => producer.sendAfter(job.message, moment - now)).as(Settlement.Done: Settlement)
      case _ => F.pure(Settlement.Release: Settlement)
    }

  private def revoke(job: JobEnvelope): F[Settlement] =
    say(JobEvent.Revoked(job.id, job.task, name, _)) *>
      write(job, JobRecord.at(job.id, job.task, JobState.Revoked, job.attempt)) *>
      state.traverse_(_.finish(job, JobState.Revoked)).as(Settlement.Done: Settlement)

  private def attempt(job: JobEnvelope): F[Settlement] = {
    val work =
      for {
        task <- F.fromOption(registry.lookup(job.task), JobFailure.UnknownTask(job.task))
        _ <- F.raiseUnless(task.accepts(job.contentType))(
          JobFailure.ContentTypeRefused(job.task, job.contentType)
        )
        running <- F.fromEither(task.prepare(job.args))
        _ <-
          if (job.options.trackStarted)
            write(job, JobRecord.at(job.id, job.task, JobState.Started, job.attempt))
          else F.unit
        _ <- say(JobEvent.Started(job.id, job.task, name, _))
        began <- F.monotonic
        _ <- adjustable.traverse_(_.paced(job.task))
        produced <- watched(job, bounded(job, running))
        _ <- write(job, JobRecord.succeeded(job.id, job.task, job.attempt, produced))
        ended <- F.monotonic
        _ <- say(JobEvent.Succeeded(job.id, job.task, name, _, (ended - began).toMillis))
        _ <- state.traverse_(_.finish(job, JobState.Success))
        _ <- carryOn(job, produced)
      } yield Settlement.Done: Settlement

    work.handleErrorWith {
      case failure: JobFailure =>
        say(JobEvent.Rejected(job.id, job.task, name, _, failure.getClass.getName)) *>
          write(job, JobRecord.rejected(job.id, job.task, job.attempt, described(failure))) *>
          state.traverse_(_.finish(job, JobState.Rejected)) *>
          F.raiseError[Settlement](failure)
      case _: JobRevoked =>
        revoke(job)
      case asked: JobRetryAsked =>
        again(job, asked.cause.getOrElse(asked), asked.after.orElse(job.options.retryAfter), insisted = true)
      case error => failed(job, error)
    }
  }

  /** Runs the job while this worker can be told to stop it. */
  private def watched(job: JobEnvelope, work: F[Array[Byte]]): F[Array[Byte]] =
    state match {
      case None => work
      case Some(held) =>
        held.start(job).flatMap { stop =>
          F.race(work, stop.get.as(JobRevoked(job.id, job.task))).flatMap {
            case Left(produced) => F.pure(produced)
            case Right(revoked) => F.raiseError[Array[Byte]](revoked)
          }
        }
    }

  /** A failure the task states is worth another attempt is re-offered. */
  private def failed(job: JobEnvelope, error: Throwable): F[Settlement] =
    again(job, error, job.options.retryAfter, insisted = registry.lookup(job.task).forall(_.retryable(error)))

  /** Offers the job again where it may be, and finally fails it where not. */
  private def again(
    job: JobEnvelope,
    error: Throwable,
    delayed: Option[FiniteDuration],
    insisted: Boolean,
  ): F[Settlement] =
    (republish, insisted && job.mayRetry) match {
      case (Some(producer), true) =>
        for {
          _ <- write(job, JobRecord.at(job.id, job.task, JobState.Retry, job.attempt))
          delay <- delayed.fold(JobOptions.retryBackoff.next[F](job.attempt)(F, entropy))(F.pure)
          _ <- producer.sendAfter(job.nextAttempt.message, delay)
          _ <- say(JobEvent.Retried(job.id, job.task, name, _, job.attempt))
          _ <- state.traverse_(_.finish(job, JobState.Retry))
        } yield Settlement.Done: Settlement
      case _ =>
        val failure = described(error, Some(job.task))
        val timedOut = error.isInstanceOf[SoftTimeLimitExceeded] || error.isInstanceOf[TimeLimitExceeded]
        val kept =
          if (timedOut) job.options.acksOnTimeout else job.options.acksOnFailure
        say(JobEvent.Failed(job.id, job.task, name, _, failure.kind)) *>
          write(job, JobRecord.failed(job.id, job.task, job.attempt, failure)) *>
          stop(job, failure) *>
          state.traverse_(_.finish(job, JobState.Failure)) *>
          (if (kept) F.pure(Settlement.Drop: Settlement) else F.raiseError[Settlement](error))
    }

  /** A failure as it will be recorded, with the worker's stack where asked. */
  private def described(error: Throwable): JobError = described(error, None)

  private def described(error: Throwable, task: Option[TaskName]): JobError = {
    val base = settings.traceFrames.fold(JobError.of(error))(JobError.withTrace(error, _))
    val foreseen = task.flatMap(registry.lookup).exists(_.expected(error))
    base.copy(expected = foreseen)
  }

  /** Publishes what should run now that this job has produced a result. */
  private def carryOn(job: JobEnvelope, produced: Array[Byte]): F[Unit] =
    republish.traverse_ { producer =>
      val next = job.continuation match {
        case step :: rest =>
          List(
            JobEnvelope(
              step.id,
              step.task,
              step.argsGiven(produced),
              job.options,
              1,
              None,
              job.stamps,
              step.contentType,
              rest,
              job.onSuccess,
              job.onError,
              Map.empty,
              step.keywords,
            )
          )
        case Nil => Nil
      }
      val watching = job.onSuccess.map(step =>
        JobEnvelope(
          step.id,
          step.task,
          step.argsGiven(produced),
          job.options,
          1,
          None,
          job.stamps,
          step.contentType,
          keywords = step.keywords,
        )
      )
      (next ++ watching.toList).traverse_(envelope => producer.send(envelope.message)) *>
        counted(job, produced, producer)
    }

  /** Counts one member into its group, and fires the callback if it is last. */
  private def counted(
    job: JobEnvelope,
    produced: Array[Byte],
    producer: Producer[F, Array[Byte]],
  ): F[Unit] =
    (job.chord, barrier) match {
      case (Some(chord), Some(store)) =>
        Barrier.arrive(store, chord, produced).flatMap {
          case None => F.unit
          case Some(all) =>
            val envelope = JobEnvelope(
              chord.callback.id,
              chord.callback.task,
              chord.callback.args.getOrElse(Wire.listOf(Wire.bytes).encode(all)),
              job.options,
              1,
              None,
              job.stamps,
              chord.callback.contentType,
              chord.andThen,
            )
            producer.send(envelope.message) *> Barrier.forget(store, chord.id)
        }
      case _ => F.unit
    }

  /** Tells the rest of a composition that it will not be run. */
  private def stop(job: JobEnvelope, failure: JobError): F[Unit] =
    job.continuation.traverse_(step =>
      write(job, JobRecord.failed(step.id, step.task, 1, failure))
    ) *>
      republish.traverse_ { producer =>
        job.onError.traverse_ { step =>
          val envelope = JobEnvelope(
            step.id,
            step.task,
            step.args.getOrElse(Wire.jobError.encode(failure)),
            job.options,
            1,
            None,
            job.stamps,
            step.contentType,
            keywords = step.keywords,
          )
          producer.send(envelope.message).void
        }
      }

  /** The soft limit lets a job clean up; the hard one stops it outright. */
  private def bounded(job: JobEnvelope, work: F[Array[Byte]]): F[Array[Byte]] =
    adjustable.fold(F.pure(Limits.none))(_.currentLimits).flatMap(told => within(job, work, told))

  private def within(job: JobEnvelope, work: F[Array[Byte]], told: Limits): F[Array[Byte]] = {
    def bound(
      effect: F[Array[Byte]],
      limit: Option[FiniteDuration],
      raised: FiniteDuration => Throwable,
    ): F[Array[Byte]] =
      limit.fold(effect)(bound => F.timeoutTo(effect, bound, F.raiseError[Array[Byte]](raised(bound))))

    bound(
      bound(
        work,
        told.soft.get(job.task).orElse(job.options.softTimeLimit),
        SoftTimeLimitExceeded(job.task, _),
      ),
      told.hard.get(job.task).orElse(job.options.hardTimeLimit),
      TimeLimitExceeded(job.task, _),
    )
  }

  /** An ignored job records nothing, unless it failed and was told to keep
    * its failures. */
  private def write(job: JobEnvelope, record: JobRecord): F[Unit] =
    if (!job.options.ignoreResult) Results.record(store, record).void
    else if (job.options.storeErrors && record.error.isDefined) Results.record(store, record).void
    else F.unit
}

object Worker {

  /** A job that will never parse is parked; anything else may be tried again. */
  val handling: Handling =
    Handling.default.copy(onError = {
      case _: JobFailure => Settlement.DeadLetter
      case _ => Settlement.Retry
    })

  /** A worker that leaves redelivery to the broker it consumes from. */
  def apply[F[_]: Temporal](
    consumer: Consumer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
    settings: WorkerSettings = WorkerSettings.default,
  ): Worker[F] =
    new Worker(consumer, registry, store, settings, None, Entropy.const[F](0.5d), None, None, None, None, Events.noop[F], "worker", None)

  /** A worker that offers a failed job again itself, on its own budget. */
  def retrying[F[_]: Temporal](
    consumer: Consumer[F, Array[Byte]],
    producer: Producer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
    settings: WorkerSettings = WorkerSettings.default,
  ): Worker[F] =
    retrying(consumer, producer, registry, store, settings, Entropy.const[F](0.5d))

  /** The same, with a stated source for the jitter its backoff mixes in. */
  def retrying[F[_]: Temporal](
    consumer: Consumer[F, Array[Byte]],
    producer: Producer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
    settings: WorkerSettings,
    entropy: Entropy[F],
  ): Worker[F] =
    new Worker(consumer, registry, store, settings, Some(producer), entropy, None, None, None, None, Events.noop[F], "worker", None)

  /** A worker that can say what it is doing and be told to stop a job. */
  def overseen[F[_]: Temporal](
    consumer: Consumer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
    revocations: Revocations[F],
    settings: WorkerSettings = WorkerSettings.default,
  ): F[Worker[F]] =
    WorkerState.create[F].map(state =>
      new Worker(
        consumer,
        registry,
        store,
        settings,
        None,
        Entropy.const[F](0.5d),
        Some(revocations),
        Some(state),
        None,
        None,
        Events.noop[F],
        "worker",
        None,
      )
    )

  /** The same worker, taking jobs no faster than the stated rate. */
  def paced[F[_]: Temporal](
    consumer: Consumer[F, Array[Byte]],
    perSecond: Double,
    burst: Int,
  ): F[Consumer[F, Array[Byte]]] =
    RateLimit.tokenBucket(consumer, perSecond, burst)

  /** A worker that also counts groups in, so a chord can fire its callback. */
  def joining[F[_]: Temporal](
    consumer: Consumer[F, Array[Byte]],
    producer: Producer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
    barrier: Cache[F, ChordId, ChordState],
    settings: WorkerSettings = WorkerSettings.default,
  ): Worker[F] =
    new Worker(
      consumer,
      registry,
      store,
      settings,
      Some(producer),
      Entropy.const[F](0.5d),
      None,
      None,
      Some(barrier),
      None,
      Events.noop[F],
      "worker",
      None,
    )

  /** A managed worker that says nothing to a feed. */
  def managed[F[_]: Temporal](
    consumer: Consumer[F, Array[Byte]],
    producer: Producer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
    revocations: Revocations[F],
    adjustable: Adjustable[F],
    barrier: Option[Cache[F, ChordId, ChordState]],
  ): F[Worker[F]] =
    managed(
      consumer,
      producer,
      registry,
      store,
      revocations,
      adjustable,
      barrier,
      Events.noop[F],
      "worker",
      WorkerSettings.default,
    )

  /** A worker whose limits, pool and lifetime a control desk may change. */
  def managed[F[_]: Temporal](
    consumer: Consumer[F, Array[Byte]],
    producer: Producer[F, Array[Byte]],
    registry: Registry[F],
    store: Cache[F, JobId, JobRecord],
    revocations: Revocations[F],
    adjustable: Adjustable[F],
    barrier: Option[Cache[F, ChordId, ChordState]],
    events: Events[F],
    name: String,
    settings: WorkerSettings,
  ): F[Worker[F]] =
    WorkerState.create[F].map(state =>
      new Worker(
        consumer,
        registry,
        store,
        settings,
        Some(producer),
        Entropy.const[F](0.5d),
        Some(revocations),
        Some(state),
        barrier,
        Some(adjustable),
        events,
        name,
        None,
      )
    )
}
