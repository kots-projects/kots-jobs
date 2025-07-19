package kots.jobs.json

import cats.effect.IO
import cats.syntax.all._
import io.circe.{Decoder, Encoder}
import kots.jobs._
import kots.jobs.mem.MemJobs
import kots.messaging.{Backoff, ConsumerSettings, Destination}
import munit.CatsEffectSuite

/** Arguments and results in the form the reference uses by default. */
class JsonCodecSuite extends CatsEffectSuite {

  private final case class Order(id: String, lines: Int, rush: Boolean)
  private final case class Priced(id: String, pence: Long)

  private implicit val orderEncoder: Encoder[Order] =
    Encoder.forProduct3("id", "lines", "rush")(o => (o.id, o.lines, o.rush))
  private implicit val orderDecoder: Decoder[Order] =
    Decoder.forProduct3("id", "lines", "rush")(Order.apply)
  private implicit val pricedEncoder: Encoder[Priced] =
    Encoder.forProduct2("id", "pence")(p => (p.id, p.pence))
  private implicit val pricedDecoder: Decoder[Priced] =
    Decoder.forProduct2("id", "pence")(Priced.apply)

  private val destination = Destination("json")
  private val settings = ConsumerSettings.default.withBackoff(Backoff.none)

  private val price: Task[IO, Order, Priced] =
    JsonCodec.task[IO, Order, Priced](TaskName("price"))(order =>
      IO.pure(Priced(order.id, order.lines * 250L + (if (order.rush) 500L else 0L)))
    )

  test("a value round-trips through its json form") {
    val codec = JsonCodec[Order]
    val order = Order("o-1", 3, rush = true)
    assertEquals(codec.decode(codec.encode(order)), Right(order))
    assertEquals(new String(codec.encode(order), "UTF-8"), """{"id":"o-1","lines":3,"rush":true}""")
  }

  test("a document of the wrong shape is refused, not guessed at") {
    val codec = JsonCodec[Order]
    assert(codec.decode("""{"id":"o-1"}""".getBytes("UTF-8")).isLeft, "a missing field was invented")
    assert(codec.decode("""{"id":1,"lines":"x","rush":1}""".getBytes("UTF-8")).isLeft)
    assert(codec.decode("not json".getBytes("UTF-8")).isLeft)
    assert(codec.decode(Array.empty[Byte]).isLeft)
  }

  test("a json task says what it writes and reads it back") {
    assertEquals(price.contentType, JsonCodec.contentType)
    assertEquals(price.contentType.value, "application/json")
    val erased = price.erased
    assert(erased.accepts(JsonCodec.contentType), "a json task refuses json")
    assert(!erased.accepts(ContentType.text), "a json task accepts plain text")
  }

  test("a json task runs end to end and its result reads back typed") {
    MemJobs.create[IO].flatMap { case (broker, store) =>
      (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
        case (producer, consumer) =>
          for {
            ids <- JobIds.counting[IO]("json")
            client = Client(producer, destination, ids, store)
            worker = Worker(consumer, Registry.empty[IO].register(price), store)
            result <- client.submit(price, Order("o-9", 4, rush = true))
            _ <- worker.step
            out <- result.poll
          } yield assertEquals(out, Some(Priced("o-9", 1500L)))
      }
    }
  }

  test("a job whose json will never parse is parked, not run") {
    MemJobs.create[IO].flatMap { case (broker, store) =>
      (broker.producer(destination), broker.consumer(destination, settings)).tupled.use {
        case (producer, consumer) =>
          val poison = JobEnvelope(
            JobId("poison"),
            price.name,
            """{"id":"o-1"}""".getBytes("UTF-8"),
            JobOptions.default,
            1,
            None,
            Set.empty,
            JsonCodec.contentType,
          )
          for {
            _ <- producer.send(poison.message)
            worker = Worker(consumer, Registry.empty[IO].register(price), store)
            _ <- worker.step
            again <- worker.step
            held <- Results.read(store, JobId("poison"))
          } yield {
            assertEquals(again, None, "an unparseable job came back")
            assertEquals(held.map(_.state), Some(JobState.Rejected))
            assertEquals(
              held.flatMap(_.error).map(_.kind),
              Some(classOf[JobFailure.Undecodable].getName),
            )
          }
      }
    }
  }
}
