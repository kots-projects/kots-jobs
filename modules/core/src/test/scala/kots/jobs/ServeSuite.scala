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
}
