package kots.jobs

import cats.effect.{Deferred, IO}
import cats.effect.testkit.TestControl
import cats.syntax.all._
import kots.cache.Cache
import kots.cache.mem.MemCache
import kots.messaging.{Backoff, Broker, ConsumerSettings, Entropy, Message}
import kots.messaging.mem.MemBroker
import munit.CatsEffectSuite

import scala.concurrent.duration._

/** A worker and a control desk end promptly and finish what they hold. */
final class ServeSuite extends CatsEffectSuite {

  private val destination = Dest.of("served")
  private val control = Dest.of("served-control")
  private val settings = ConsumerSettings.default.withBackoff(Backoff.none)
  private val idle = WorkerSettings.default.pollingEvery(1.hour)

  private def broker: IO[Broker[IO, Array[Byte]]] = MemBroker.create[IO, Array[Byte]](Entropy.const[IO](0.5d))

  private def held(registry: Registry[IO])(
    work: (Client[IO], Worker[IO]) => IO[Unit]
  ): IO[Unit] =
    (broker, MemCache.of[IO, JobId, JobRecord]).tupled.flatMap { case (mq, store) =>
      (mq.producer(destination), mq.consumer(destination, settings)).tupled.use { case (producer, consumer) =>
        JobIds.counting[IO]("served").flatMap(ids =>
          work(Client(producer, destination, ids, store), Worker(consumer, registry, store, idle))
        )
      }
    }

  test("a serving worker released while idle ends without waiting out its poll") {
    TestControl
      .executeEmbed(IO.ref(Duration.Zero).flatMap { took =>
        held(Registry.empty[IO]) { (_, worker) =>
          IO.monotonic.flatMap(start =>
            worker.serve.use(_ => IO.sleep(1.second)) *> IO.monotonic.flatMap(end => took.set(end - start))
          )
        } *> took.get
      })
      .assertEquals(1.second)
  }

  test("a job in flight when a serving worker is released finishes and is recorded") {
    TestControl
      .executeEmbed((IO.deferred[Unit], IO.deferred[Unit], IO.ref(Option.empty[Int])).tupled.flatMap {
        case (entered, gate, out) =>
          val slow = Task.of(TaskName("slow"), Codecs.number, Codecs.number)(n => entered.complete(()) *> gate.get.as(n))
          val registry = Registry.empty[IO].register(slow)
          held(registry) { (client, worker) =>
            for {
              handle <- client.submit(slow, 7)
              serving <- worker.serve.allocated
              _ <- entered.get
              releasing <- serving._2.start
              _ <- gate.complete(())
              _ <- releasing.joinWithNever
              result <- handle.poll
              _ <- out.set(result)
            } yield ()
          } *> out.get
      })
      .assertEquals(Some(7))
  }

  private def blocking(entered: Deferred[IO, Unit], gate: Deferred[IO, Unit]): IO[Cache[IO, String, Reply]] =
    MemCache.of[IO, String, Reply].map { replies =>
      new Cache[IO, String, Reply] {
        def get(key: String): IO[Option[Reply]] = replies.get(key)
        def put(key: String, value: Reply): IO[Unit] = entered.complete(()) *> gate.get *> replies.put(key, value)
        def modify[A](key: String)(f: Option[Reply] => (Option[Reply], A)): IO[A] = replies.modify(key)(f)
        def remove(key: String): IO[Unit] = replies.remove(key)
        def clear: IO[Unit] = replies.clear
      }
    }

  test("a command being answered when a desk is released is answered and settled") {
    TestControl
      .executeEmbed((IO.deferred[Unit], IO.deferred[Unit]).tupled.flatMap { case (entered, gate) =>
        for {
          mq <- broker
          replies <- blocking(entered, gate)
          adjustable <- Adjustable.create[IO](1)
          state <- WorkerState.create[IO]
          results <- MemCache.of[IO, JobId, JobRecord]
          desk = ControlDesk("alpha", mq, replies, adjustable, state, Registry.empty[IO], results, None, control)
          ping = Message(ControlCodec.command.encode(Command.Ping), Map(ControlBus.requestHeader -> "r1"), None)
          _ <- mq.producer(control).use(_.send(ping))
          serving <- desk.serve.allocated
          _ <- entered.get
          releasing <- serving._2.start
          _ <- gate.complete(())
          _ <- releasing.joinWithNever
          answer <- replies.get(ControlBus.key(JobId("r1"), "alpha"))
          _ <- IO.sleep(settings.lease * 2)
          left <- mq.consumer(control, ConsumerSettings.default).use(_.receive)
        } yield (answer, left.isEmpty)
      })
      .assertEquals((Some(Reply.Ok: Reply), true))
  }

  test("a desk released while an answer hangs ends at the answer's deadline") {
    TestControl
      .executeEmbed((IO.deferred[Unit], IO.deferred[Unit]).tupled.flatMap { case (entered, never) =>
        for {
          mq <- broker
          replies <- blocking(entered, never)
          adjustable <- Adjustable.create[IO](1)
          state <- WorkerState.create[IO]
          results <- MemCache.of[IO, JobId, JobRecord]
          desk = ControlDesk("alpha", mq, replies, adjustable, state, Registry.empty[IO], results, None, control)
          ping = Message(ControlCodec.command.encode(Command.Ping), Map(ControlBus.requestHeader -> "r1"), None)
          _ <- mq.producer(control).use(_.send(ping))
          serving <- desk.serve.allocated
          _ <- entered.get
          started <- IO.monotonic
          _ <- serving._2
          ended <- IO.monotonic
        } yield ended - started
      })
      .assertEquals(ControlBus.answerWithin)
  }

  private def faulting(sink: cats.effect.Ref[IO, List[JobEvent]] => Events[IO]): IO[(Int, List[(String, String)])] =
    TestControl
      .executeEmbed((IO.ref(List.empty[JobEvent]), IO.ref(0), IO.deferred[Int]).tupled.flatMap { case (seen, calls, done) =>
        val noted = Task.of(TaskName("noted"), Codecs.number, Codecs.number)(n => done.complete(n).as(n))
        val registry = Registry.empty[IO].register(noted)
        (broker, MemCache.of[IO, JobId, JobRecord]).tupled.flatMap { case (mq, store) =>
          (mq.producer(destination), mq.consumer(destination, settings)).tupled.use { case (producer, real) =>
            val flaky = new kots.messaging.Consumer[IO, Array[Byte]] {
              def receive: IO[Option[kots.messaging.Delivery[IO, Array[Byte]]]] =
                calls.getAndUpdate(_ + 1).flatMap(n =>
                  if (n == 0) IO.raiseError(new IllegalStateException("lost")) else real.receive
                )
              def receiveBatch(max: Int): IO[List[kots.messaging.Delivery[IO, Array[Byte]]]] = real.receiveBatch(max)
              def ackAll(deliveries: List[kots.messaging.Delivery[IO, Array[Byte]]]): IO[Unit] = real.ackAll(deliveries)
              def rejectAll(deliveries: List[kots.messaging.Delivery[IO, Array[Byte]]]): IO[Unit] =
                real.rejectAll(deliveries)
              def releaseAll(deliveries: List[kots.messaging.Delivery[IO, Array[Byte]]]): IO[Unit] =
                real.releaseAll(deliveries)
              def extendAll(deliveries: List[kots.messaging.Delivery[IO, Array[Byte]]], by: FiniteDuration): IO[Unit] =
                real.extendAll(deliveries, by)
            }
            for {
              revoked <- (MemCache.of[IO, JobId, Revocation], MemCache.of[IO, Stamp, Revocation]).mapN(Revocations(_, _))
              adjustable <- Adjustable.create[IO](1)
              worker <- Worker.managed(
                flaky,
                producer,
                registry,
                store,
                revoked,
                adjustable,
                None,
                sink(seen),
                "flaky",
                WorkerSettings.default.withConcurrency(1),
              )
              ids <- JobIds.counting[IO]("flaky")
              _ <- Client(producer, destination, ids, store).submit(noted, 5)
              out <- worker.serve.surround(done.get)
              faults <- seen.get.map(_.collect { case e: JobEvent.WorkerFault => (e.worker, e.kind) })
            } yield (out, faults)
          }
        }
      })

  test("a receive that fails is reported, and the serving worker goes on to its next job") {
    faulting(Events.held(_)).assertEquals((5, List(("flaky", "IllegalStateException"))))
  }

  test("a fault the event sink cannot take still leaves the serving worker going on") {
    faulting(seen =>
      new Events[IO] {
        def emit(event: JobEvent): IO[Unit] = event match {
          case _: JobEvent.WorkerFault => IO.raiseError(new IllegalStateException("sink down"))
          case other => seen.update(_ :+ other)
        }
      }
    ).map(_._1).assertEquals(5)
  }
}
