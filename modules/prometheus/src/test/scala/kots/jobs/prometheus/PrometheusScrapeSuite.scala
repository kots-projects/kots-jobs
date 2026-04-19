package kots.jobs.prometheus

import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all._
import io.prometheus.metrics.exporter.httpserver.HTTPServer
import io.prometheus.metrics.model.registry.PrometheusRegistry
import kots.jobs._
import kots.jobs.mem.MemJobs
import kots.messaging.{Backoff, ConsumerSettings, Destination}
import munit.CatsEffectSuite

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import scala.concurrent.duration._

/** A live workload, scraped by a running Prometheus and read back from it. */
final class PrometheusScrapeSuite extends CatsEffectSuite {

  override def munitIOTimeout: Duration = 180.seconds

  private val exporterPort = 19097
  private val destination = Destination("scraped")

  private val prometheusUrl = sys.env.getOrElse("PROMETHEUS_URL", "http://127.0.0.1:9092")

  private val echo: Task[IO, String, String] =
    Task.of(TaskName("scraped-echo"), kots.messaging.Codec.utf8, kots.messaging.Codec.utf8)(IO.pure)

  private def exporter(registry: PrometheusRegistry): Resource[IO, HTTPServer] =
    Resource.make(
      IO.blocking(HTTPServer.builder().port(exporterPort).registry(registry).buildAndStart())
    )(server => IO.blocking(server.close()))

  private def query(expression: String): IO[String] =
    IO.blocking {
      val client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()
      val request = HttpRequest
        .newBuilder(URI.create(s"$prometheusUrl/api/v1/query?query=$expression"))
        .timeout(java.time.Duration.ofSeconds(5))
        .GET()
        .build()
      client.send(request, HttpResponse.BodyHandlers.ofString()).body()
    }

  private def untilSeries(expression: String, within: FiniteDuration): IO[String] = {
    lazy val poll: IO[String] =
      query(expression).flatMap { body =>
        if (body.contains("\"value\"")) IO.pure(body) else IO.sleep(1.second) *> poll
      }
    poll.timeoutTo(within, IO.pure(""))
  }

  private def workload(registry: PrometheusRegistry): IO[Unit] = {
    val feed = PrometheusEvents[IO](registry)
    MemJobs.create[IO].flatMap { case (broker, store) =>
      (
        broker.producer(destination),
        broker.consumer(destination, ConsumerSettings.default.withBackoff(Backoff.none)),
      ).tupled.use { case (producer, consumer) =>
        for {
          ids <- JobIds.counting[IO]("scraped")
          client = Client(producer, destination, ids, store).telling(feed)
          revoked <- (
            kots.cache.mem.MemCache.of[IO, JobId, Revocation],
            kots.cache.mem.MemCache.of[IO, Stamp, Revocation],
          ).tupled.map { case (byId, byStamp) => Revocations(byId, byStamp) }
          adjustable <- Adjustable.create[IO](2)
          worker <- Worker.managed(
            consumer,
            producer,
            Registry.empty[IO].register(echo),
            store,
            revoked,
            adjustable,
            None,
            feed,
            "scraped-worker",
            WorkerSettings.default,
          )
          _ <- List.range(0, 5).traverse_(n => client.submit(echo, s"job-$n"))
          _ <- worker.drain
        } yield ()
      }
    }
  }

  test("a live workload's series are visible through the query api") {
    val registry = new PrometheusRegistry()
    exporter(registry).use { _ =>
      for {
        _ <- workload(registry)
        succeeded <- untilSeries("jobs_succeeded_total", 60.seconds)
        sent <- untilSeries("jobs_sent_total", 60.seconds)
        duration <- untilSeries("job_duration_seconds_count", 60.seconds)
      } yield {
        assert(succeeded.contains("\"value\""), s"no succeeded series was scraped: $succeeded")
        assert(succeeded.contains("scraped-echo"), s"the task label was not scraped: $succeeded")
        assert(sent.contains("\"value\""), s"no sent series was scraped: $sent")
        assert(duration.contains("\"value\""), s"no duration series was scraped: $duration")
      }
    }
  }
}
