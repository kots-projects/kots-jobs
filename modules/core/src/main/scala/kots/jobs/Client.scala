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
  events: Events[F],
  signer: Signer[F],
)(implicit F: Temporal[F]) {

  /** The same client, sealing everything it publishes. */
  def sealing(seal: Signer[F]): Client[F] =
    new Client(producers, routes, ids, store, events, seal)

  /** The same client, telling a feed about everything it publishes. */
  def telling(feed: Events[F]): Client[F] =
    new Client(producers, routes, ids, store, feed, signer)

  private def sent(id: JobId, task: TaskName): F[Unit] =
    F.realTimeInstant.flatMap(now => events.emit(JobEvent.Sent(id, task, now)))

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
      sealed_ <- signer.seal(envelope)
      _ <-
        if (options.ignoreResult) F.unit
        else Results.record(store, JobRecord.pending(id, task.name)).void
      message = routed(sealed_.message, route)
      _ <- options.countdown.fold(producer.send(message))(producer.sendAfter(message, _))
      _ <- sent(id, task.name)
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
      route = routes.of(head.name)
      envelope = JobEnvelope(
        first,
        head.name,
        head.argsFor(value),
        head.options,
        1,
        head.options.expiresAfter.map(now + _),
        head.stamps,
        head.contentType,
        steps,
      )
      producer <- F.fromOption(
        producers.get(route.destination),
        JobFailure.Unroutable(head.name, route.destination.name),
      )
      sealed_ <- signer.seal(envelope)
      _ <- if (head.options.ignoreResult) F.unit else Results.record(store, JobRecord.pending(first, head.name)).void
      message = routed(sealed_.message, route)
      _ <- head.options.countdown.fold(producer.send(message))(producer.sendAfter(message, _))
      _ <- sent(first, head.name)
    } yield new JobResult(last, chain.resultCodec, store)

  /** Publishes a job named by its task, with its arguments already encoded.
    * What an operator's surface and a foreign wire format both need. */
  def submitRaw(
    task: TaskName,
    args: Array[Byte],
    options: JobOptions,
    contentType: ContentType,
    stamps: Set[Stamp] = Set.empty,
  ): F[JobId] =
    for {
      id <- ids.next
      now <- F.realTime
      route = routes.of(task)
      envelope = JobEnvelope(
        id,
        task,
        args,
        options,
        1,
        options.expiresAfter.map(now + _),
        stamps,
        contentType,
      )
      producer <- F.fromOption(
        producers.get(route.destination),
        JobFailure.Unroutable(task, route.destination.name),
      )
      sealed_ <- signer.seal(envelope)
      _ <-
        if (options.ignoreResult) F.unit
        else Results.record(store, JobRecord.pending(id, task)).void
      _ <- options.countdown.fold(producer.send(routed(sealed_.message, route)))(
        producer.sendAfter(routed(sealed_.message, route), _)
      )
      _ <- sent(id, task)
    } yield id

  /** Publishes one signature, on its own argument where it has one. */
  def submit[A, B](signature: Signature[F, A, B], value: A): F[JobResult[F, B]] =
    submitRaw(
      signature.name,
      signature.argsFor(value),
      signature.options,
      signature.contentType,
      signature.stamps,
    ).map(id => new JobResult(id, signature.result, store))

  /** Publishes every member of a group at once. */
  def submit[A, B](group: Group[F, A, B], value: A): F[GroupResult[F, B]] =
    published(group, value, None).map(ids => new GroupResult(ids, group.resultCodec, store))

  /** Publishes a group and the job that runs on everything it produces. */
  def submit[A, B, C](chord: Chord[F, A, B, C], value: A): F[JobResult[F, C]] =
    for {
      barrier <- ids.next
      callbackId <- ids.next
      later <- chord.after.traverse(_ => ids.next)
      body = chord.after.zip(later).map { case (step, id) => step.copy(id = id) }
      callback = chord.callback.step(callbackId)
      _ <- published(chord.group, value, Some((ChordId(barrier.value), callback, body)))
    } yield new JobResult(body.lastOption.map(_.id).getOrElse(callbackId), chord.resultCodec, store)

  private def published[A, B](
    group: Group[F, A, B],
    value: A,
    barrier: Option[(ChordId, Step, List[Step])],
  ): F[List[JobId]] =
    for {
      now <- F.realTime
      members <- group.members.zipWithIndex.traverse { case (member, index) =>
        ids.next.map(id => (member, index, id))
      }
      _ <- members.traverse_ { case (member, index, id) =>
        val route = routes.of(member.name)
        val envelope = JobEnvelope(
          id,
          member.name,
          member.argsFor(value),
          member.options,
          1,
          member.options.expiresAfter.map(now + _),
          member.stamps,
          member.contentType,
          Nil,
          Nil,
          Nil,
          Map.empty,
          None,
          barrier.map { case (chordId, callback, body) =>
            ChordRef(chordId, index, group.size, callback, body)
          },
        )
        for {
          producer <- F.fromOption(
            producers.get(route.destination),
            JobFailure.Unroutable(member.name, route.destination.name),
          )
          sealed_ <- signer.seal(envelope)
          _ <- if (member.options.ignoreResult) F.unit else Results.record(store, JobRecord.pending(id, member.name)).void
          message = routed(sealed_.message, route)
          _ <- member.options.countdown.fold(producer.send(message))(producer.sendAfter(message, _))
          _ <- sent(id, member.name)
        } yield ()
      }
    } yield members.map(_._3)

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
    new Client(Map(destination -> producer), Routes.to(destination), ids, store, Events.noop[F], Signer.none[F])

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
      .map(opened => new Client(opened.toMap, routes, ids, store, Events.noop[F], Signer.none[F]))
}
