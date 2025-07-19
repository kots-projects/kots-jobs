package kots.jobs.mem

import cats.effect.IO
import cats.effect.kernel.Resource
import kots.cache.Cache
import kots.jobs.{JobId, JobRecord, JobsContract}
import kots.messaging.Broker

/** The contract against the in-process pair. */
class MemJobsSuite extends JobsContract {

  def pair: Resource[IO, (Broker[IO, Array[Byte]], Cache[IO, JobId, JobRecord])] =
    Resource.eval(MemJobs.create[IO])
}
