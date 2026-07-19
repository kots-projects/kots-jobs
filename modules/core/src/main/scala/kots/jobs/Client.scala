package kots.jobs

import cats.effect.kernel.{Resource, Temporal}
import cats.syntax.all._
import kots.cache.Cache
import kots.messaging.{Broker, Destination, Message, Producer}

/** Publishes jobs for a worker to run and hands back a result to wait on. */
final class Client[F[_]] private (
  producers: Map[Destination, Producer[F, Array[Byte]]],
  routes: Routes,
  ids: JobIds[F],
  store: Cache[F, JobId, JobRecord],
)(implicit F: Temporal[F]) {

  /** Publishes one job under the task's own options. */
  def submit[A, B](task: Task[F, A, B], value: A): F[JobResult[F, B]] =
    submit(task, value, task.options)

  /** Publishes one job and returns the handle its result will appear under. */
  def submit[A, B](task: Task[F, A, B], value: A, options: JobOptions): F[JobResult[F, B]] =
    submit(task, value, options, Set.empty[Stamp])

  /** The same, labelling the job so a branch of them can be revoked at once. */
  def submit[A, B](
    task: Task[F, A, B],
    value: A,
    options: JobOptions,
    stamps: Set[Stamp],
  ): F[JobResult[F, B]] =
    for {
      id <- ids.next
      now <- F.realTime
      route = routes.of(task.name)
      envelope = JobEnvelope(
        id,
        task.name,
        task.args.encode(value),
        options,
        1,
        options.expiresAfter.map(now + _),
        stamps,
        task.contentType,
      )
      producer <- F.fromOption(
        producers.get(route.destination),
        JobFailure.Unroutable(task.name, route.destination.name),
      )
      _ <-
        if (options.ignoreResult) F.unit
        else Results.record(store, JobRecord.pending(id, task.name)).void
      message = routed(envelope.message, route)
      _ <- options.countdown.fold(producer.send(message))(producer.sendAfter(message, _))
    } yield new JobResult(id, task.result, store)

  /** Publishes a chain: every step is given its identity before the first runs. */
  def submit[A, B](chain: Chain[F, A, B], value: A): F[JobResult[F, B]] =
    for {
      first <- ids.next
      later <- chain.tail.traverse(_ => ids.next)
      steps = chain.tail.zip(later).map { case (step, id) => step.copy(id = id) }
      last = steps.lastOption.map(_.id).getOrElse(first)
      now <- F.realTime
      head = chain.head
      route = routes.of(head.task.name)
      envelope = JobEnvelope(
        first,
        head.task.name,
        head.task.args.encode(value),
        head.options,
        1,
        head.options.expiresAfter.map(now + _),
        head.stamps,
        head.task.contentType,
        steps,
      )
      producer <- F.fromOption(
        producers.get(route.destination),
        JobFailure.Unroutable(head.task.name, route.destination.name),
      )
      _ <- Results.record(store, JobRecord.pending(first, head.task.name)).void
      _ <- producer.send(routed(envelope.message, route))
    } yield new JobResult(last, chain.resultCodec, store)

  private def routed(message: Message[Array[Byte]], route: Route): Message[Array[Byte]] =
    route.priority
      .fold(message)(p => message.withProperties(message.properties.withPriority(p)))
      .copy(key = route.key)
}

object Client {

  /** A client publishing everything to one destination. */
  def apply[F[_]: Temporal](
    producer: Producer[F, Array[Byte]],
    ids: JobIds[F],
    store: Cache[F, JobId, JobRecord],
  ): Client[F] =
    apply(producer, Destination("jobs"), ids, store)

  def apply[F[_]: Temporal](
    producer: Producer[F, Array[Byte]],
    destination: Destination,
    ids: JobIds[F],
    store: Cache[F, JobId, JobRecord],
  ): Client[F] =
    new Client(Map(destination -> producer), Routes.to(destination), ids, store)

  /** A client that opens one producer per destination its table names. */
  def routed[F[_]: Temporal](
    broker: Broker[F, Array[Byte]],
    routes: Routes,
    ids: JobIds[F],
    store: Cache[F, JobId, JobRecord],
  ): Resource[F, Client[F]] =
    routes.destinations.toList
      .sortBy(_.name)
      .traverse(destination => broker.producer(destination).map(destination -> _))
      .map(opened => new Client(opened.toMap, routes, ids, store))
}
