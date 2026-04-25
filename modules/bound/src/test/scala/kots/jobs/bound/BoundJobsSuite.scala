package kots.jobs.bound

import cats.effect.IO
import cats.effect.kernel.Resource
import dev.profunktor.redis4cats.Redis
import dev.profunktor.redis4cats.RedisCommands
import dev.profunktor.redis4cats.effect.Log.NoOp._
import kots.cache.Cache
import kots.cache.redis.{Namespace, RedisCache}
import kots.jobs._
import kots.messaging.Broker
import kots.messaging.amqp.AmqpSettings

import java.util.UUID

/** The same contract, against a broker and a store outside this process. */
class BoundJobsSuite extends JobsContract {

  private def ns(raw: String): Namespace = Namespace.parse(raw).fold(message => fail(message), identity)

  private lazy val amqp = AmqpSettings.local("amqp://127.0.0.1:5672")
  private lazy val redisUri = "redis://127.0.0.1:6380"
  private lazy val namespace = s"jobs-${UUID.randomUUID()}"

  private lazy val redis: (RedisCommands[IO, String, String], IO[Unit]) =
    Redis[IO].utf8(redisUri).allocated.unsafeRunSync()(munitIORuntime)

  override def afterAll(): Unit = {
    redis._2.unsafeRunSync()(munitIORuntime)
    super.afterAll()
  }

  def pair: Resource[IO, (Broker[IO, Array[Byte]], Cache[IO, JobId, JobRecord])] =
    BoundJobs.create[IO](amqp, redisUri, ns(namespace), resultsFor = None)

  override def barrier: IO[Cache[IO, ChordId, ChordState]] =
    IO {
      RedisCache.of[IO, ChordId, ChordState](
        redis._1,
        JobCodecs.chordId,
        JobCodecs.chordState,
        ns(s"$namespace-barrier"),
        None,
      )
    }

  override def runs: IO[Cache[IO, String, LastRun]] =
    IO {
      RedisCache.of[IO, String, LastRun](
        redis._1,
        JobCodecs.entryName,
        JobCodecs.lastRun,
        ns(s"$namespace-runs-${UUID.randomUUID()}"),
        None,
      )
    }

  override def leases: IO[Cache[IO, String, Lease]] =
    IO {
      RedisCache.of[IO, String, Lease](
        redis._1,
        JobCodecs.entryName,
        JobCodecs.lease,
        ns(s"$namespace-leases-${UUID.randomUUID()}"),
        None,
      )
    }

  override def revocations: IO[Revocations[IO]] =
    IO {
      Revocations(
        RedisCache.of[IO, JobId, Revocation](
          redis._1,
          JobCodecs.jobId,
          JobCodecs.revocation,
          ns(s"$namespace-revoked"),
          None,
        ),
        RedisCache.of[IO, Stamp, Revocation](
          redis._1,
          JobCodecs.stamp,
          JobCodecs.revocation,
          ns(s"$namespace-stamped"),
          None,
        ),
      )
    }
}
