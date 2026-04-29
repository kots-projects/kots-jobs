package kots.jobs.prometheus

import cats.effect.IO
import cats.syntax.all._
import io.prometheus.metrics.model.registry.PrometheusRegistry
import io.prometheus.metrics.model.snapshots.CounterSnapshot

import scala.jdk.CollectionConverters._
import kots.jobs._
import munit.CatsEffectSuite

import java.time.Instant

/** Every signal the feed carries is visible in a registry snapshot. */
class PrometheusEventsSuite extends CatsEffectSuite {

  private val at = Instant.parse("2026-01-01T00:00:00Z")
  private val id = JobId("j-1")
  private val task = TaskName("echo")
  private val worker = "alpha"

  private def told(events: List[JobEvent]): IO[PrometheusRegistry] = {
    val registry = new PrometheusRegistry()
    val bound = PrometheusEvents[IO](registry)
    events.traverse_(bound.emit).as(registry)
  }

  private def names(registry: PrometheusRegistry): Set[String] =
    registry.scrape().asScala.map(_.getMetadata.getName).toSet

  private def counted(registry: PrometheusRegistry, series: String): List[(Map[String, String], Double)] =
    registry
      .scrape()
      .asScala
      .filter(_.getMetadata.getName == series)
      .collect { case counter: CounterSnapshot => counter }
      .flatMap(_.getDataPoints.asScala.map { point =>
        val labels = point.getLabels.asScala.map(label => label.getName -> label.getValue).toMap
        (labels, point.getValue)
      })
      .toList

  test("every job signal becomes a series a scrape can read") {
    told(
      List(
        JobEvent.Sent(id, task, at),
        JobEvent.Received(id, task, worker, at),
        JobEvent.Started(id, task, worker, at),
        JobEvent.Succeeded(id, task, worker, at, 250L),
        JobEvent.Failed(id, task, worker, at, "java.lang.Exception"),
        JobEvent.Retried(id, task, worker, at, 2),
        JobEvent.Revoked(id, task, worker, at),
        JobEvent.Rejected(id, task, worker, at, "java.lang.Exception"),
        JobEvent.WorkerOnline(worker, at),
        JobEvent.WorkerHeartbeat(worker, at),
        JobEvent.WorkerOffline(worker, at),
        JobEvent.WorkerFault(worker, at, "IllegalStateException"),
      )
    ).map { registry =>
      val present = names(registry)
      List(
        "jobs_sent",
        "jobs_received",
        "jobs_started",
        "jobs_succeeded",
        "jobs_failed",
        "jobs_retried",
        "jobs_revoked",
        "jobs_rejected",
        "worker_heartbeats",
        "job_duration_seconds",
      ).foreach(series => assert(present.contains(series), s"$series is not in the scrape: $present"))
      assertEquals(
        counted(registry, "jobs_received").map(_._1),
        List(Map("task" -> "echo", "worker" -> "alpha")),
      )
    }
  }

  test("a job that ran twice is counted twice and its time is observed") {
    told(List(JobEvent.Succeeded(id, task, worker, at, 250L), JobEvent.Succeeded(id, task, worker, at, 250L)))
      .map { registry =>
        assertEquals(
          counted(registry, "jobs_succeeded"),
          List((Map("task" -> "echo", "worker" -> "alpha"), 2.0d)),
        )
        assert(names(registry).contains("job_duration_seconds"), "no duration was observed")
      }
  }

  test("nothing a job was given is visible in a scrape") {
    val secret = "a-very-secret-argument"
    told(List(JobEvent.Sent(JobId(secret), TaskName("echo"), at))).map { registry =>
      val labels = counted(registry, "jobs_sent").flatMap(_._1.values)
      assert(!labels.exists(_.contains(secret)), s"a scrape carried a job's identity: $labels")
      assertEquals(labels, List("echo"))
    }
  }
}
