package kots.jobs.http

import cats.effect.IO
import cats.syntax.all._
import kots.cache.mem.MemCache
import kots.jobs._
import kots.jobs.mem.MemJobs
import kots.messaging.{Codec, Destination}
import kots.oauth2.core.{Audience, ClientId, Issuer, JwtId, KeyId, Scopes, Subject}
import kots.oauth2.jose.{Alg, Jwk, Jwks, Jwt, JwtClaims, SigningKey}
import munit.CatsEffectSuite
import org.http4s._
import org.http4s.headers.Authorization
import org.http4s.implicits._

import java.security.interfaces.RSAPublicKey
import java.security.{KeyPair, KeyPairGenerator}
import java.time.Instant
import java.util.Base64
import scala.concurrent.duration._

/** What the surface answers, and what it refuses. */
class JobsApiSuite extends CatsEffectSuite {

  private val echo: Task[IO, String, String] =
    Task.of(TaskName("echo"), Codec.utf8, Codec.utf8)(IO.pure)

  private val registry = Registry.empty[IO].register(echo)
  private val destination = Dest.of("api")

  private lazy val pair: KeyPair = {
    val generator = KeyPairGenerator.getInstance("RSA")
    generator.initialize(2048)
    generator.generateKeyPair()
  }

  private def named(raw: String): KeyId =
    KeyId.from(raw).getOrElse(fail("a key identity this library will not read"))

  private lazy val kid = named("api-1")

  private lazy val keys: Jwks = {
    val encoder = Base64.getUrlEncoder.withoutPadding
    val rsa = pair.getPublic.asInstanceOf[RSAPublicKey]
    def unsigned(value: BigInt): String = {
      val bytes = value.toByteArray
      encoder.encodeToString(if (bytes.head == 0) bytes.tail else bytes)
    }
    Jwk
      .rsa(kid, Alg.RS256, unsigned(BigInt(rsa.getModulus)), unsigned(BigInt(rsa.getPublicExponent)))
      .map(key => Jwks(List(key)))
      .getOrElse(fail("the public key is not one this library reads"))
  }

  private def token(scopes: List[String]): String = {
    val now = Instant.now()
    val claims = JwtClaims(
      issuer = Issuer.from("https://issuer.invalid").getOrElse(fail("issuer")),
      subject = Subject.from("operator").getOrElse(fail("subject")),
      audience = List(Audience.from("kots-jobs").getOrElse(fail("audience"))),
      clientId = ClientId.from("console").getOrElse(fail("client")),
      scopes = Scopes.from(scopes).getOrElse(fail("scopes")),
      issuedAt = now.minusSeconds(5),
      expiresAt = now.plusSeconds(300),
      tokenId = JwtId.from("t-1").getOrElse(fail("token id")),
    )
    Jwt
      .issue(SigningKey(kid, Alg.RS256, pair.getPrivate), claims)
      .getOrElse(fail("the token would not issue"))
  }

  private def bearer(scopes: List[String]): Header.ToRaw =
    Authorization(Credentials.Token(AuthScheme.Bearer, token(scopes)))

  private final case class Rig(api: JobsApi[IO], audit: Audit[IO], client: Client[IO], desk: ControlDesk[IO], adjustable: Adjustable[IO])

  private def rig: IO[Rig] =
    MemJobs.create[IO].flatMap { case (broker, store) =>
      broker.producer(destination).allocated.flatMap { case (producer, _) =>
        for {
          ids <- JobIds.counting[IO]("api")
          audit <- Audit.create[IO]
          presences <- MemCache.of[IO, String, Presence]
          byId <- MemCache.of[IO, JobId, Revocation]
          byStamp <- MemCache.of[IO, Stamp, Revocation]
          roster = Roster(presences)
          now <- IO.realTimeInstant
          control = Dest.of("alpha-control")
          _ <- roster.announce(Presence("alpha", control, now))
          client = Client(producer, destination, ids, store)
          replies <- MemCache.of[IO, String, Reply]
          controlIds <- JobIds.counting[IO]("api-control")
          adjustable <- Adjustable.create[IO](1)
          state <- WorkerState.create[IO]
          desk = ControlDesk("alpha", broker, replies, adjustable, state, registry, store, None, control)
          api = JobsApi(
            client,
            registry,
            store,
            roster,
            Revocations(byId, byStamp),
            Guard(keys, audit),
            List("alpha"),
            ControlBus(broker, roster, replies, controlIds),
          )
        } yield Rig(api, audit, client, desk, adjustable)
      }
    }

  private def run(api: JobsApi[IO], request: Request[IO]): IO[(Status, String)] =
    api.routes.orNotFound.run(request).flatMap(response =>
      response.as[String].map(response.status -> _)
    )

  test("a read with the right scope answers") {
    rig.flatMap { r =>
      run(r.api, Request[IO](Method.GET, uri"/tasks").putHeaders(bearer(List("jobs:read"))))
        .map { case (status, body) =>
          assertEquals(status, Status.Ok)
          assertEquals(body, """["echo"]""")
        }
    }
  }

  test("a read with no token is refused and the refusal carries no state") {
    rig.flatMap { r =>
      for {
        out <- run(r.api, Request[IO](Method.GET, uri"/tasks"))
        recorded <- r.audit.denials
      } yield {
        assertEquals(out._1, Status.Unauthorized)
        assertEquals(out._2, "", "a refusal carried a body")
        assertEquals(recorded.map(_.reason), List("no bearer token"))
      }
    }
  }

  test("a token another key signed is refused") {
    rig.flatMap { r =>
      val other = {
        val generator = KeyPairGenerator.getInstance("RSA")
        generator.initialize(2048)
        generator.generateKeyPair()
      }
      val now = Instant.now()
      val claims = JwtClaims(
        issuer = Issuer.from("https://issuer.invalid").getOrElse(fail("issuer")),
        subject = Subject.from("operator").getOrElse(fail("subject")),
        audience = List(Audience.from("kots-jobs").getOrElse(fail("audience"))),
        clientId = ClientId.from("console").getOrElse(fail("client")),
        scopes = Scopes.from(List("jobs:read")).getOrElse(fail("scopes")),
        issuedAt = now.minusSeconds(5),
        expiresAt = now.plusSeconds(300),
        tokenId = JwtId.from("t-2").getOrElse(fail("token id")),
      )
      val forged = Jwt
        .issue(SigningKey(kid, Alg.RS256, other.getPrivate), claims)
        .getOrElse(fail("the token would not issue"))
      for {
        out <- run(
          r.api,
          Request[IO](Method.GET, uri"/tasks")
            .putHeaders(Authorization(Credentials.Token(AuthScheme.Bearer, forged))),
        )
        recorded <- r.audit.denials
      } yield {
        assertEquals(out._1, Status.Unauthorized)
        assert(recorded.exists(_.reason.startsWith("the token does not verify")))
      }
    }
  }

  test("a token without the scope is refused and the audit names the scope") {
    rig.flatMap { r =>
      for {
        out <- run(
          r.api,
          Request[IO](Method.POST, uri"/jobs/echo")
            .putHeaders(bearer(List("jobs:read")))
            .withEntity("one"),
        )
        recorded <- r.audit.denials
      } yield {
        assertEquals(out._1, Status.Forbidden)
        assertEquals(out._2, "")
        assertEquals(recorded.flatMap(_.missing), List(Scope.write))
        assert(recorded.exists(_.reason.contains("jobs:write")))
      }
    }
  }

  test("a write with the right scope publishes a job the reader can find") {
    rig.flatMap { r =>
      for {
        submitted <- run(
          r.api,
          Request[IO](Method.POST, uri"/jobs/echo")
            .putHeaders(bearer(List("jobs:write")))
            .withEntity("one"),
        )
        id = submitted._2.split("\"").toList.lift(3).getOrElse("")
        read <- run(
          r.api,
          Request[IO](Method.GET, Uri.unsafeFromString(s"/jobs/$id"))
            .putHeaders(bearer(List("jobs:read"))),
        )
      } yield {
        assertEquals(submitted._1, Status.Ok)
        assert(id.nonEmpty, s"no identity came back: ${submitted._2}")
        assertEquals(read._1, Status.Ok)
        assert(read._2.contains("\"state\":\"pending\""), read._2)
      }
    }
  }

  test("a job nobody submitted is not found rather than invented") {
    rig.flatMap { r =>
      run(
        r.api,
        Request[IO](Method.GET, uri"/jobs/never").putHeaders(bearer(List("jobs:read"))),
      ).map(out => assertEquals(out._1, Status.NotFound))
    }
  }

  test("the workers a reader sees are the ones present") {
    rig.flatMap { r =>
      run(r.api, Request[IO](Method.GET, uri"/workers").putHeaders(bearer(List("jobs:read"))))
        .map { case (status, body) =>
          assertEquals(status, Status.Ok)
          assert(body.contains("\"worker\":\"alpha\""), body)
        }
    }
  }

  test("revoking needs the write scope and records the revocation") {
    rig.flatMap { r =>
      for {
        refused <- run(
          r.api,
          Request[IO](Method.POST, uri"/jobs/j-1/revoke").putHeaders(bearer(List("jobs:read"))),
        )
        allowed <- run(
          r.api,
          Request[IO](Method.POST, uri"/jobs/j-1/revoke").putHeaders(bearer(List("jobs:write"))),
        )
      } yield {
        assertEquals(refused._1, Status.Forbidden)
        assertEquals(allowed._1, Status.Ok)
        assert(allowed._2.contains("j-1"), allowed._2)
      }
    }
  }

  test("an operator command needs the admin scope, which a writer does not have") {
    rig.flatMap { r =>
      for {
        refused <- run(
          r.api,
          Request[IO](Method.POST, uri"/workers/alpha/rate-limit/echo?perSecond=4")
            .putHeaders(bearer(List("jobs:write"))),
        )
        allowed <- run(
          r.api,
          Request[IO](Method.POST, uri"/workers/alpha/rate-limit/echo?perSecond=4")
            .putHeaders(bearer(List("jobs:admin"))),
        )
        recorded <- r.audit.denials
      } yield {
        assertEquals(refused._1, Status.Forbidden)
        assertEquals(allowed._1, Status.Ok)
        assertEquals(recorded.flatMap(_.missing), List(Scope.admin))
      }
    }
  }

  test("an operator rate limit reaches the worker and changes its pacing for the task") {
    rig.flatMap { r =>
      for {
        out <- run(
          r.api,
          Request[IO](Method.POST, uri"/workers/alpha/rate-limit/echo?perSecond=4")
            .putHeaders(bearer(List("jobs:admin"))),
        )
        taken <- r.desk.step.iterateUntil(_.isDefined).timeout(10.seconds)
        limits <- r.adjustable.currentLimits
      } yield {
        assertEquals(out._1, Status.Ok)
        assertEquals(taken, Some(Command.RateLimit(TaskName("echo"), Some(4.0d)): Command))
        assertEquals(limits.rate.get(TaskName("echo")), Some(4.0d))
      }
    }
  }

  test("a rate limit for a worker that is not present is not found and sends nothing") {
    rig.flatMap { r =>
      run(
        r.api,
        Request[IO](Method.POST, uri"/workers/omega/rate-limit/echo?perSecond=4")
          .putHeaders(bearer(List("jobs:admin"))),
      ).map(out => assertEquals(out._1, Status.NotFound))
    }
  }

  test("a rate that is not a positive number is refused") {
    rig.flatMap { r =>
      List("four", "0", "-1", "NaN", "Infinity").traverse { raw =>
        run(
          r.api,
          Request[IO](Method.POST, Uri.unsafeFromString(s"/workers/alpha/rate-limit/echo?perSecond=$raw"))
            .putHeaders(bearer(List("jobs:admin"))),
        ).map(_._1)
      }.map(statuses => assertEquals(statuses, List.fill(5)(Status.BadRequest)))
    }
  }

  test("a rate limit without a rate clears the worker's limit for the task") {
    rig.flatMap { r =>
      val admin = bearer(List("jobs:admin"))
      for {
        _ <- run(r.api, Request[IO](Method.POST, uri"/workers/alpha/rate-limit/echo?perSecond=4").putHeaders(admin))
        _ <- r.desk.step.iterateUntil(_.isDefined).timeout(10.seconds)
        out <- run(r.api, Request[IO](Method.POST, uri"/workers/alpha/rate-limit/echo").putHeaders(admin))
        taken <- r.desk.step.iterateUntil(_.isDefined).timeout(10.seconds)
        limits <- r.adjustable.currentLimits
      } yield {
        assertEquals(out._1, Status.Ok)
        assertEquals(taken, Some(Command.RateLimit(TaskName("echo"), None): Command))
        assertEquals(limits.rate.get(TaskName("echo")), None)
      }
    }
  }

  test("a rate limit for a task the registry does not hold is not found") {
    rig.flatMap { r =>
      run(
        r.api,
        Request[IO](Method.POST, uri"/workers/alpha/rate-limit/unknown?perSecond=4")
          .putHeaders(bearer(List("jobs:admin"))),
      ).map(out => assertEquals(out._1, Status.NotFound))
    }
  }

  test("the queue read lists the destinations of the route table under the read scope") {
    rig.flatMap { r =>
      for {
        listed <- run(r.api, Request[IO](Method.GET, uri"/queues").putHeaders(bearer(List("jobs:read"))))
        refused <- run(r.api, Request[IO](Method.GET, uri"/queues"))
      } yield {
        assertEquals(listed, (Status.Ok, s"""["${destination.name}"]"""))
        assertEquals(refused._1, Status.Unauthorized)
      }
    }
  }

  test("an operator time limit reaches the worker, and a malformed one is refused") {
    rig.flatMap { r =>
      val admin = bearer(List("jobs:admin"))
      for {
        out <- run(r.api, Request[IO](Method.POST, uri"/workers/alpha/time-limit/echo?soft=1.5&hard=3").putHeaders(admin))
        taken <- r.desk.step.iterateUntil(_.isDefined).timeout(10.seconds)
        limits <- r.adjustable.currentLimits
        refused <- List("soft=0", "hard=-1", "soft=x", "hard=Infinity", "soft=0.0001").traverse(q =>
          run(r.api, Request[IO](Method.POST, Uri.unsafeFromString(s"/workers/alpha/time-limit/echo?$q")).putHeaders(admin))
            .map(_._1)
        )
        absent <- run(r.api, Request[IO](Method.POST, uri"/workers/omega/time-limit/echo?soft=1").putHeaders(admin))
      } yield {
        assertEquals(out._1, Status.Ok)
        assertEquals(taken, Some(Command.TimeLimit(TaskName("echo"), Some(1500.millis), Some(3.seconds)): Command))
        assertEquals((limits.soft.get(TaskName("echo")), limits.hard.get(TaskName("echo"))), (Some(1500.millis), Some(3.seconds)))
        assertEquals(refused, List.fill(5)(Status.BadRequest))
        assertEquals(absent._1, Status.NotFound)
      }
    }
  }

  test("a time limit without soft or hard clears the worker's limits for the task") {
    rig.flatMap { r =>
      val admin = bearer(List("jobs:admin"))
      for {
        _ <- run(r.api, Request[IO](Method.POST, uri"/workers/alpha/time-limit/echo?soft=1&hard=2").putHeaders(admin))
        _ <- r.desk.step.iterateUntil(_.isDefined).timeout(10.seconds)
        out <- run(r.api, Request[IO](Method.POST, uri"/workers/alpha/time-limit/echo").putHeaders(admin))
        _ <- r.desk.step.iterateUntil(_.isDefined).timeout(10.seconds)
        limits <- r.adjustable.currentLimits
      } yield {
        assertEquals(out._1, Status.Ok)
        assertEquals((limits.soft.get(TaskName("echo")), limits.hard.get(TaskName("echo"))), (None, None))
      }
    }
  }
}
