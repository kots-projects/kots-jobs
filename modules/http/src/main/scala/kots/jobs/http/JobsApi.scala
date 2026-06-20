package kots.jobs.http

import cats.effect.kernel.Async
import cats.syntax.all._
import io.circe.Json
import kots.jobs._
import org.http4s._
import org.http4s.dsl.Http4sDsl
import org.http4s.headers.Authorization
import org.http4s.headers.`Content-Type`

import java.nio.charset.StandardCharsets.UTF_8
import scala.concurrent.duration._

/** The read and write surface an operator drives, behind a bearer token. */
final class JobsApi[F[_]] private (
  client: Client[F],
  registry: Registry[F],
  results: kots.cache.Cache[F, JobId, JobRecord],
  roster: Roster[F],
  revocations: Revocations[F],
  guard: Guard[F],
  workers: List[String],
  bus: ControlBus[F],
)(implicit F: Async[F])
  extends Http4sDsl[F] {

  private def json(value: Json): F[Response[F]] =
    F.pure(
      Response[F](Status.Ok)
        .withEntity(value.noSpaces)
        .withContentType(`Content-Type`(MediaType.application.json))
    )

  /** A refusal says that it is a refusal and nothing else. */
  private def refuse(refusal: Refusal): F[Response[F]] =
    F.pure(refusal match {
      case Refusal.NoToken => Response[F](Status.Unauthorized)
      case _: Refusal.BadToken => Response[F](Status.Unauthorized)
      case _: Refusal.MissingScope => Response[F](Status.Forbidden)
    })

  private def guarded(request: Request[F], scope: Scope)(work: F[Response[F]]): F[Response[F]] =
    guard
      .allows(
        request.uri.path.renderString,
        request.headers.get[Authorization].map(_.credentials.renderString),
        scope,
      )
      .flatMap {
        case Left(refusal) => refuse(refusal)
        case Right(_) => work
      }

  private def seconds(raw: String): Option[FiniteDuration] =
    raw.toDoubleOption.filter(s => s > 0 && s < Int.MaxValue).map(s => (s * 1000).round.millis).filter(_ > Duration.Zero)

  val routes: HttpRoutes[F] = HttpRoutes.of[F] {
    case request @ GET -> Root / "tasks" =>
      guarded(request, Scope.read) {
        json(Json.arr(registry.names.toList.map(_.value).sorted.map(Json.fromString): _*))
      }

    case request @ GET -> Root / "workers" =>
      guarded(request, Scope.read) {
        roster.present(workers).flatMap(present =>
          json(
            Json.arr(
              present.map(p =>
                Json.obj(
                  "worker" -> Json.fromString(p.worker),
                  "control" -> Json.fromString(p.control.name),
                  "beatingAt" -> Json.fromString(p.beatingAt.toString),
                )
              ): _*
            )
          )
        )
      }

    case request @ GET -> Root / "jobs" / id =>
      guarded(request, Scope.read) {
        Results.read(results, JobId(id)).flatMap {
          case None => F.pure(Response[F](Status.NotFound))
          case Some(held) =>
            json(
              Json.obj(
                "id" -> Json.fromString(held.id.value),
                "task" -> Json.fromString(held.task.value),
                "state" -> Json.fromString(held.state.name),
                "attempt" -> Json.fromInt(held.attempt),
                "error" -> held.error.fold(Json.Null)(e => Json.fromString(e.kind)),
              )
            )
        }
      }

    case request @ POST -> Root / "jobs" / task =>
      guarded(request, Scope.write) {
        request.as[String].flatMap { body =>
          client
            .submitRaw(TaskName(task), body.getBytes(UTF_8), JobOptions.default, ContentType.text)
            .flatMap(id => json(Json.obj("id" -> Json.fromString(id.value))))
        }
      }

    case request @ POST -> Root / "jobs" / id / "revoke" =>
      guarded(request, Scope.write) {
        val terminate = request.uri.query.params.get("terminate").contains("true")
        revocations.revoke(JobId(id), terminate) *> json(Json.obj("revoked" -> Json.fromString(id)))
      }

    case request @ GET -> Root / "queues" =>
      guarded(request, Scope.read) {
        json(Json.arr(client.destinations.toList.map(_.name).distinct.sorted.map(Json.fromString): _*))
      }

    case request @ POST -> Root / "workers" / worker / "time-limit" / task =>
      guarded(request, Scope.admin) {
        val params = request.uri.query.params
        (params.get("soft").traverse(seconds), params.get("hard").traverse(seconds)).tupled match {
          case None => F.pure(Response[F](Status.BadRequest))
          case Some(_) if registry.lookup(TaskName(task)).isEmpty => F.pure(Response[F](Status.NotFound))
          case Some((soft, hard)) =>
            bus.tell(worker, Command.TimeLimit(TaskName(task), soft, hard)).flatMap {
              case false => F.pure(Response[F](Status.NotFound))
              case true =>
                json(
                  Json.obj(
                    "worker" -> Json.fromString(worker),
                    "task" -> Json.fromString(task),
                    "soft" -> soft.fold(Json.Null)(d => Json.fromDoubleOrNull(d.toMillis / 1000.0)),
                    "hard" -> hard.fold(Json.Null)(d => Json.fromDoubleOrNull(d.toMillis / 1000.0)),
                  )
                )
            }
        }
      }

    case request @ POST -> Root / "workers" / worker / "rate-limit" / task =>
      guarded(request, Scope.admin) {
        request.uri.query.params.get("perSecond").traverse(raw => raw.toDoubleOption.filter(r => r > 0 && !r.isInfinite)) match {
          case None => F.pure(Response[F](Status.BadRequest))
          case Some(_) if registry.lookup(TaskName(task)).isEmpty => F.pure(Response[F](Status.NotFound))
          case Some(rate) =>
            bus.tell(worker, Command.RateLimit(TaskName(task), rate)).flatMap {
              case false => F.pure(Response[F](Status.NotFound))
              case true =>
                json(
                  Json.obj(
                    "worker" -> Json.fromString(worker),
                    "task" -> Json.fromString(task),
                    "perSecond" -> rate.fold(Json.Null)(Json.fromDoubleOrNull),
                  )
                )
            }
        }
      }
  }
}

object JobsApi {

  def apply[F[_]: Async](
    client: Client[F],
    registry: Registry[F],
    results: kots.cache.Cache[F, JobId, JobRecord],
    roster: Roster[F],
    revocations: Revocations[F],
    guard: Guard[F],
    workers: List[String],
    bus: ControlBus[F],
  ): JobsApi[F] =
    new JobsApi(client, registry, results, roster, revocations, guard, workers, bus)
}
