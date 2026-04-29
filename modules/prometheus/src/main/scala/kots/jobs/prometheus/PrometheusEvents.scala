package kots.jobs.prometheus

import cats.effect.kernel.Sync
import io.prometheus.metrics.core.metrics.{Counter, Histogram}
import io.prometheus.metrics.model.registry.PrometheusRegistry
import kots.jobs.{Events, JobEvent}

/** Binds the event feed to the metrics client. No payload is observable. */
object PrometheusEvents {

  private val taskLabel = "task"
  private val workerLabel = "worker"

  def apply[F[_]](registry: PrometheusRegistry)(implicit F: Sync[F]): Events[F] = {
    val sent = counter(registry, "jobs_sent_total", "Jobs published.", taskLabel)
    val received = counter(registry, "jobs_received_total", "Jobs taken by a worker.", taskLabel, workerLabel)
    val started = counter(registry, "jobs_started_total", "Jobs begun.", taskLabel, workerLabel)
    val succeeded = counter(registry, "jobs_succeeded_total", "Jobs that succeeded.", taskLabel, workerLabel)
    val failed = counter(registry, "jobs_failed_total", "Jobs that failed.", taskLabel, workerLabel)
    val retried = counter(registry, "jobs_retried_total", "Jobs offered again.", taskLabel, workerLabel)
    val revoked = counter(registry, "jobs_revoked_total", "Jobs revoked.", taskLabel, workerLabel)
    val rejected = counter(registry, "jobs_rejected_total", "Jobs parked.", taskLabel, workerLabel)
    val heartbeats = counter(registry, "worker_heartbeats_total", "Worker heartbeats.", workerLabel)
    val duration =
      Histogram
        .builder()
        .name("job_duration_seconds")
        .help("How long a job took to run.")
        .labelNames(taskLabel, workerLabel)
        .register(registry)

    new Events[F] {
      def emit(event: JobEvent): F[Unit] =
        F.delay {
          event match {
            case e: JobEvent.Sent => sent.labelValues(e.task.value).inc()
            case e: JobEvent.Received => received.labelValues(e.task.value, e.worker).inc()
            case e: JobEvent.Started => started.labelValues(e.task.value, e.worker).inc()
            case e: JobEvent.Succeeded =>
              succeeded.labelValues(e.task.value, e.worker).inc()
              duration.labelValues(e.task.value, e.worker).observe(e.millis.toDouble / 1000d)
            case e: JobEvent.Failed => failed.labelValues(e.task.value, e.worker).inc()
            case e: JobEvent.Retried => retried.labelValues(e.task.value, e.worker).inc()
            case e: JobEvent.Revoked => revoked.labelValues(e.task.value, e.worker).inc()
            case e: JobEvent.Rejected => rejected.labelValues(e.task.value, e.worker).inc()
            case e: JobEvent.WorkerOnline => heartbeats.labelValues(e.worker).inc()
            case e: JobEvent.WorkerHeartbeat => heartbeats.labelValues(e.worker).inc()
            case _: JobEvent.WorkerOffline => ()
            case _: JobEvent.WorkerFault => ()
          }
        }
    }
  }

  private def counter(
    registry: PrometheusRegistry,
    name: String,
    help: String,
    labels: String*
  ): Counter =
    Counter.builder().name(name).help(help).labelNames(labels: _*).register(registry)
}
