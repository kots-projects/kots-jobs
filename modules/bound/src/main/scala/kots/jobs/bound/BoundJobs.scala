package kots.jobs.bound

import cats.effect.kernel.{Async, Resource}
import cats.syntax.all._
import dev.profunktor.redis4cats.Redis
import dev.profunktor.redis4cats.effect.Log
import kots.cache.Cache
import kots.cache.redis.{Namespace, RedisCache}
import kots.jobs._
import kots.messaging.amqp.{AmqpBroker, AmqpSettings}
import kots.messaging.{Broker, Entropy}

import scala.concurrent.duration.FiniteDuration

/** The pair a deployment uses: a broker for jobs, a store for results. */
object BoundJobs {

  /** A broker and a result store, opened together and closed together. */
  def create[F[_]: Log](
    amqp: AmqpSettings,
    redisUri: String,
    namespace: Namespace,
    resultsFor: Option[FiniteDuration],
  )(implicit F: Async[F]): Resource[F, (Broker[F, Array[Byte]], Cache[F, JobId, JobRecord])] =
    for {
      broker <- AmqpBroker.bytes[F](amqp, Entropy.system[F])
      commands <- Redis[F].utf8(redisUri)
      store = RedisCache.of[F, JobId, JobRecord](
        commands,
        JobCodecs.jobId,
        JobCodecs.jobRecord,
        namespace,
        resultsFor,
      )
    } yield (broker, store)
}
