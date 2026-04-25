package kots.jobs.bound

import cats.effect.IO
import cats.effect.kernel.Ref
import cats.syntax.all._
import dev.profunktor.redis4cats.Redis
import dev.profunktor.redis4cats.RedisCommands
import dev.profunktor.redis4cats.effect.Log.NoOp._
import kots.cache.Cache
import kots.cache.redis.{Namespace, RedisCache}
import kots.jobs._
import kots.messaging._
import kots.messaging.amqp.{AmqpBroker, AmqpSettings}
import munit.CatsEffectSuite

import java.util.UUID
import scala.concurrent.duration._
import scala.sys.process._
import scala.util.chaining._

/** What happens to work in flight when the things it depends on go away. */
class HardeningSuite extends CatsEffectSuite {

  private def ns(raw: String): Namespace = Namespace.parse(raw).fold(message => fail(message), identity)

  override def munitIOTimeout: Duration = 300.seconds

  private lazy val amqp = AmqpSettings.local("amqp://127.0.0.1:5672")
  private lazy val redisUri = "redis://127.0.0.1:6380"

  private lazy val redis: (RedisCommands[IO, String, String], IO[Unit]) =
    Redis[IO].utf8(redisUri).allocated.unsafeRunSync()(munitIORuntime)

  override def afterAll(): Unit = {
    redis._2.unsafeRunSync()(munitIORuntime)
    super.afterAll()
  }

  private def store(namespace: String): Cache[IO, JobId, JobRecord] =
    RedisCache.of[IO, JobId, JobRecord](
      redis._1,
      JobCodecs.jobId,
      JobCodecs.jobRecord,
      ns(namespace),
      None,
    )

  private def compose(what: String*): IO[Int] =
    IO.blocking(Process("docker" +: "compose" +: what, new java.io.File(".")).!)

  /** Whatever the case does, the stack is answering again when it ends. */
  private def restarting[A](work: IO[A]): IO[A] =
    work.guarantee(compose("up", "-d", "--wait", "rabbitmq").void *> ready)

  /** Polls for a broker that answers, against a deadline (R-25). */
  private def ready: IO[Unit] =
    IO.monotonic.flatMap { started =>
      def loop: IO[Unit] =
        AmqpBroker.bytes[IO](amqp, Entropy.system[IO]).use(_ => IO.unit).attempt.flatMap {
          case Right(_) => IO.unit
          case Left(failure) =>
            IO.monotonic.flatMap(now =>
              if (now - started >= 120.seconds) IO.raiseError(failure)
              else IO.sleep(500.millis) *> loop
            )
        }
      loop
    }

  override def beforeEach(context: BeforeEach): Unit =
    ready.unsafeRunSync()(munitIORuntime)

  /** A consumer whose closing is allowed to fail, because its broker died. */
  private def consumerUse[A](
    broker: kots.messaging.Broker[IO, Array[Byte]],
    destination: Destination,
    held: ConsumerSettings,
  )(work: Consumer[IO, Array[Byte]] => IO[A]): IO[A] =
    broker.consumer(destination, held).allocated.flatMap { case (consumer, close) =>
      work(consumer).guarantee(close.attempt.void)
    }

  /** A broker whose closing is allowed to fail, because it has just died. */
  private def brokerUse[A](work: kots.messaging.Broker[IO, Array[Byte]] => IO[A]): IO[A] =
    AmqpBroker.bytes[IO](amqp, Entropy.system[IO]).allocated.flatMap { case (broker, close) =>
      work(broker).guarantee(close.attempt.void)
    }

  private def settings(lease: FiniteDuration) =
    ConsumerSettings.default.withBackoff(Backoff.none).withLease(lease)

  test("a job in flight when the broker goes away comes back and is not lost") {
    val destination = Destination(s"hardening-${UUID.randomUUID()}")
    val namespace = s"hardening-${UUID.randomUUID()}"
    val results = store(namespace)
    Ref.of[IO, Int](0).flatMap { runs =>
      val slow: Task[IO, String, String] =
        Task.of(TaskName("slow"), Codec.utf8, Codec.utf8)(value =>
          runs.update(_ + 1) *> IO.sleep(6.seconds).as(value)
        )
      val registry = Registry.empty[IO].register(slow)
      brokerUse { broker =>
        for {
          _ <- broker.admin.declare(destination)
          _ <- broker.producer(destination).use { producer =>
            JobIds
              .counting[IO](s"h-${UUID.randomUUID()}")
              .flatMap(ids => Client(producer, destination, ids, results).submit(slow, "one").void)
          }
          settled <- consumerUse(broker, destination, settings(4.seconds))(consumer =>
            Worker(consumer, registry, results, WorkerSettings.default.holdingFor(4.seconds)).step.attempt
          ).start
          _ <- IO.sleep(1.second)
          _ <- compose("restart", "rabbitmq")
          outcome <- settled.joinWithNever
          first <- runs.get
        } yield {
          assert(outcome.isLeft, "settling a job the broker no longer knows about reported success")
          assertEquals(first, 1)
        }
      }
    }.pipe(restarting)
  }

  test("a job the broker takes back is run again and ends recorded once") {
    val destination = Destination(s"hardening-${UUID.randomUUID()}")
    val namespace = s"hardening-${UUID.randomUUID()}"
    val results = store(namespace)
    Ref.of[IO, Int](0).flatMap { runs =>
      val counted: Task[IO, String, String] =
        Task.of(TaskName("counted"), Codec.utf8, Codec.utf8)(value => runs.update(_ + 1).as(value))
      val registry = Registry.empty[IO].register(counted)
      brokerUse { broker =>
        for {
          _ <- broker.admin.declare(destination)
          id <- broker.producer(destination).use { producer =>
            JobIds
              .counting[IO](s"h-${UUID.randomUUID()}")
              .flatMap(ids => Client(producer, destination, ids, results).submit(counted, "one"))
          }
          _ <- broker
            .consumer(destination, settings(30.seconds))
            .use(consumer => Worker(consumer, registry, results).step)
          state <- id.state
          held <- Results.read(results, id.id)
          ran <- runs.get
          _ <- broker.admin.delete(destination).attempt
        } yield {
          assertEquals(state, JobState.Success)
          assertEquals(held.map(_.attempt), Some(1))
          assertEquals(ran, 1, "a job ran more than once without being taken back")
        }
      }
    }
  }

  test("a result that cannot be stored fails loudly and is not reported done") {
    val destination = Destination(s"hardening-${UUID.randomUUID()}")
    val failing = new Cache[IO, JobId, JobRecord] {
      def get(key: JobId): IO[Option[JobRecord]] = IO.pure(None)
      def put(key: JobId, value: JobRecord): IO[Unit] =
        IO.raiseError(new IllegalStateException("the store is not answering"))
      def modify[A](key: JobId)(f: Option[JobRecord] => (Option[JobRecord], A)): IO[A] =
        IO.raiseError(new IllegalStateException("the store is not answering"))
      def remove(key: JobId): IO[Unit] = IO.unit
      def clear: IO[Unit] = IO.unit
    }
    Ref.of[IO, Int](0).flatMap { runs =>
      val counted: Task[IO, String, String] =
        Task.of(TaskName("counted"), Codec.utf8, Codec.utf8)(value => runs.update(_ + 1).as(value))
      val registry = Registry.empty[IO].register(counted)
      brokerUse { broker =>
        for {
          _ <- broker.admin.declare(destination)
          _ <- broker.producer(destination).use(producer =>
            producer.send(
              JobEnvelope(JobId("stored-nowhere"), counted.name, Codec.utf8.encode("one")).message
            )
          )
          _ <- consumerUse(broker, destination, settings(30.seconds))(consumer =>
            Worker(consumer, registry, failing).step.attempt
          )
          depth <- broker.admin.depth(destination)
          ran <- runs.get
          again <- consumerUse(broker, destination, settings(30.seconds))(consumer =>
            Worker(consumer, registry, failing).step
          )
          _ <- broker.admin.delete(destination).attempt
        } yield {
          assertEquals(ran, 1, "the job did not run")
          assertEquals(
            depth.getOrElse(0L),
            1L,
            "the job was acknowledged although nothing was stored",
          )
          assert(again.isDefined, "a job whose result was never stored did not come back")
        }
      }
    }
  }

  test("a job whose hold cannot be renewed is stopped rather than left to finish") {
    val destination = Destination(s"hardening-${UUID.randomUUID()}")
    val namespace = s"hardening-${UUID.randomUUID()}"
    val results = store(namespace)
    (Ref.of[IO, Boolean](false), Ref.of[IO, Boolean](false)).tupled.flatMap {
      case (finished, cleaned) =>
        val slow: Task[IO, String, String] =
          Task.of(TaskName("slow"), Codec.utf8, Codec.utf8)(value =>
            (IO.sleep(20.seconds) *> finished.set(true).as(value)).onCancel(cleaned.set(true))
          )
        val registry = Registry.empty[IO].register(slow)
        brokerUse { broker =>
          for {
            _ <- broker.admin.declare(destination)
            _ <- broker.producer(destination).use { producer =>
              JobIds
                .counting[IO](s"h-${UUID.randomUUID()}")
                .flatMap(ids => Client(producer, destination, ids, results).submit(slow, "one").void)
            }
            outcome <- consumerUse(broker, destination, settings(2.seconds))(consumer =>
              Worker(consumer, registry, results, WorkerSettings.default.holdingFor(2.seconds)).step.attempt
            ).start
            _ <- IO.sleep(1.second)
            _ <- compose("restart", "rabbitmq")
            out <- outcome.joinWithNever
            ended <- finished.get
            tidied <- cleaned.get
          } yield {
            assert(out.isLeft, "a job that could not be settled reported success")
            assertEquals(ended, false, "a job nobody could settle ran to completion anyway")
            assertEquals(tidied, true, "a stopped job did not get to clean up")
          }
        }
    }.pipe(restarting)
  }
}
