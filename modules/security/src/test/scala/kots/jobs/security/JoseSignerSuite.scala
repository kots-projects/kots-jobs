package kots.jobs.security

import cats.effect.IO
import cats.syntax.all._
import kots.cache.mem.MemCache
import kots.jobs._
import kots.jobs.mem.MemJobs
import kots.messaging.{Backoff, Codec, ConsumerSettings, Destination}
import kots.oauth2.core.KeyId
import kots.oauth2.jose.{Alg, Jwk, Jwks}
import munit.CatsEffectSuite

import java.security.interfaces.RSAPublicKey
import java.security.{KeyPair, KeyPairGenerator}
import java.util.Base64

/** A sealed envelope, and what happens to one that is not. */
class JoseSignerSuite extends CatsEffectSuite {

  private val kid =
    KeyId.from("jobs-1").getOrElse(fail("a key identity this library will not read"))
  private val destination = Dest.of("sealed")
  private val settings = ConsumerSettings.default.withBackoff(Backoff.none)

  private val echo: Task[IO, String, String] =
    Task.of(TaskName("echo"), Codec.utf8, Codec.utf8)(IO.pure)

  private val registry = Registry.empty[IO].register(echo)

  private def keyPair: KeyPair = {
    val generator = KeyPairGenerator.getInstance("RSA")
    generator.initialize(2048)
    generator.generateKeyPair()
  }

  private def jwks(pair: KeyPair, under: KeyId): Jwks = {
    val encoder = Base64.getUrlEncoder.withoutPadding
    val rsa = pair.getPublic.asInstanceOf[RSAPublicKey]
    def unsigned(value: BigInt): String = {
      val bytes = value.toByteArray
      encoder.encodeToString(if (bytes.head == 0) bytes.tail else bytes)
    }
    Jwk
      .rsa(under, Alg.RS256, unsigned(BigInt(rsa.getModulus)), unsigned(BigInt(rsa.getPublicExponent)))
      .map(key => Jwks(List(key)))
      .getOrElse(fail("the public key is not a key this library reads"))
  }

  private def signer(pair: KeyPair): Signer[IO] =
    JoseSigner[IO](Alg.RS256, kid, pair.getPrivate, jwks(pair, kid))

  private def envelope: JobEnvelope =
    JobEnvelope(JobId("j-1"), echo.name, Codec.utf8.encode("one"))

  test("what a seal covers is the same after the journey as before it") {
    val seal = signer(keyPair)
    seal.seal(envelope).map { sealed_ =>
      val read = JobEnvelope
        .read(kots.messaging.Envelope(kots.messaging.MessageId("m"), sealed_.message, 1, redelivered = false))
        .getOrElse(fail("a sealed envelope did not read back"))
      assertEquals(Canonical.of(read), Canonical.of(sealed_))
      assertEquals(read.seal, sealed_.seal)
    }
  }

  test("a sealed envelope verifies against the key that sealed it") {
    val seal = signer(keyPair)
    seal.seal(envelope).flatMap(seal.verify).map(read => assertEquals(read.id, JobId("j-1")))
  }

  test("an envelope with no seal is refused where one is required") {
    signer(keyPair)
      .verify(envelope)
      .attempt
      .map(out => assertEquals(out.left.toOption.map(_.getClass), Some(classOf[JobFailure.Unsealed])))
  }

  test("a seal from another key does not hold") {
    val theirs = signer(keyPair)
    val mine = signer(keyPair)
    theirs
      .seal(envelope)
      .flatMap(mine.verify)
      .attempt
      .map(out => assertEquals(out.left.toOption.map(_.getClass), Some(classOf[JobFailure.SealBroken])))
  }

  test("a payload changed after sealing does not hold") {
    val seal = signer(keyPair)
    seal
      .seal(envelope)
      .map(_.copy(args = Codec.utf8.encode("two")))
      .flatMap(seal.verify)
      .attempt
      .map(out => assertEquals(out.left.toOption.map(_.getClass), Some(classOf[JobFailure.SealBroken])))
  }

  test("a header beside the seal changed after sealing does not hold") {
    val seal = signer(keyPair)
    seal
      .seal(envelope)
      .map(_.copy(task = TaskName("something-else")))
      .flatMap(seal.verify)
      .attempt
      .map(out => assertEquals(out.left.toOption.map(_.getClass), Some(classOf[JobFailure.SealBroken])))
  }

  test("an option changed after sealing does not hold") {
    val seal = signer(keyPair)
    seal
      .seal(envelope)
      .map(held => held.copy(options = held.options.withMaxAttempts(99)))
      .flatMap(seal.verify)
      .attempt
      .map(out => assertEquals(out.left.toOption.map(_.getClass), Some(classOf[JobFailure.SealBroken])))
  }

  test("a stamp added after sealing does not hold") {
    val seal = signer(keyPair)
    seal
      .seal(envelope)
      .map(_.stamped(Stamp("group", "theirs")))
      .flatMap(seal.verify)
      .attempt
      .map(out => assertEquals(out.left.toOption.map(_.getClass), Some(classOf[JobFailure.SealBroken])))
  }

  test("a worker that requires a seal runs a sealed job and parks an unsealed one") {
    val seal = signer(keyPair)
    MemJobs.create[IO].flatMap { case (broker, store) =>
      (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
        case (producer, consumer) =>
          val worker = Worker(consumer, registry, store).requiring(seal)
          for {
            ids <- JobIds.counting[IO]("sealed")
            client = Client(producer, destination, ids, store).sealing(seal)
            good <- client.submit(echo, "one")
            _ <- worker.step
            ran <- good.poll
            _ <- producer.send(JobEnvelope(JobId("bare"), echo.name, Codec.utf8.encode("two")).message)
            _ <- worker.step
            again <- worker.step
            parked <- Results.read(store, JobId("bare"))
          } yield {
            assertEquals(ran, Some("one"))
            assertEquals(again, None, "an unsealed job was offered again")
            assertEquals(parked.map(_.state), Some(JobState.Rejected))
            assertEquals(
              parked.flatMap(_.error).map(_.kind),
              Some(classOf[JobFailure.Unsealed].getName),
            )
          }
      }
    }
  }

  test("a signer with no private key verifies but will not seal") {
    val pair = keyPair
    val sealing = signer(pair)
    val verifying = JoseSigner.verifying[IO](Alg.RS256, kid, jwks(pair, kid))
    for {
      refused <- verifying.seal(envelope).attempt
      sealed_ <- sealing.seal(envelope)
      accepted <- verifying.verify(sealed_)
    } yield {
      assertEquals(
        refused.left.toOption.map(_.getClass),
        Some(classOf[JobFailure.SealBroken]),
        "a signer with no private key sealed something",
      )
      assertEquals(accepted.id, JobId("j-1"))
    }
  }

  test("a worker that requires no seal runs a job that carries none") {
    MemJobs.create[IO].flatMap { case (broker, store) =>
      (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
        case (producer, consumer) =>
          for {
            ids <- JobIds.counting[IO]("unsealed")
            client = Client(producer, destination, ids, store)
            result <- client.submit(echo, "one")
            _ <- Worker(consumer, registry, store).step
            ran <- result.poll
          } yield assertEquals(ran, Some("one"))
      }
    }
  }
}
