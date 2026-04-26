package kots.jobs

import cats.effect.SyncIO
import kots.cache.mem.MemCache
import munit.FunSuite

import java.time.Instant

/** What needs no timer runs on a synchronous effect. */
final class SyncPathSuite extends FunSuite {

  test("a monitor folds events on a synchronous effect") {
    val seen = Monitor
      .create[SyncIO]
      .flatMap(monitor => monitor(JobEvent.WorkerOnline("w", Instant.EPOCH)) *> monitor.snapshot)
      .unsafeRunSync()
    assertEquals(seen.workers.keySet, Set("w"))
  }

  test("a handle polls its store on a synchronous effect") {
    val polled = MemCache
      .of[SyncIO, JobId, JobRecord]
      .flatMap(store => new JobResult(JobId("j"), Codecs.number, store).poll)
      .unsafeRunSync()
    assertEquals(polled, None)
  }

  test("a group reads its members on a synchronous effect") {
    val ready = MemCache
      .of[SyncIO, JobId, JobRecord]
      .flatMap(store => new GroupResult(List(JobId("a")), Codecs.number, store).completedCount)
      .unsafeRunSync()
    assertEquals(ready, 0)
  }
}
