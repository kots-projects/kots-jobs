package kots.jobs

import munit.FunSuite

class JobCodecsSuite extends FunSuite {

  private def roundTrip(record: JobRecord): Unit = {
    val text = JobCodecs.jobRecord.encode(record)
    val read = JobCodecs.jobRecord.decode(text)
    assertEquals(read.map(_.id), Right(record.id))
    assertEquals(read.map(_.task), Right(record.task))
    assertEquals(read.map(_.state), Right(record.state))
    assertEquals(read.map(_.attempt), Right(record.attempt))
    assertEquals(read.map(_.error), Right(record.error))
    assertEquals(
      read.map(_.result.map(_.toList)),
      Right(record.result.map(_.toList)),
    )
  }

  test("a pending record round-trips") {
    roundTrip(JobRecord.pending(JobId("j-1"), TaskName("echo")))
  }

  test("a successful record round-trips with its result bytes") {
    roundTrip(JobRecord.succeeded(JobId("j-2"), TaskName("echo"), 2, "one".getBytes("UTF-8")))
  }

  test("a result of arbitrary bytes round-trips") {
    val bytes = Array.range(-128, 128).map(_.toByte)
    roundTrip(JobRecord.succeeded(JobId("j-3"), TaskName("bin"), 1, bytes))
  }

  test("a failed record round-trips with its error") {
    roundTrip(JobRecord.failed(JobId("j-4"), TaskName("echo"), 3, JobError("K", "why")))
  }

  test("an error description with the field separator in it round-trips") {
    roundTrip(JobRecord.failed(JobId("j-5"), TaskName("echo"), 1, JobError("K", "a|b|c")))
  }

  test("text that is not a record is refused rather than guessed") {
    assert(JobCodecs.jobRecord.decode("nonsense").isLeft)
    assert(JobCodecs.jobRecord.decode("").isLeft)
  }

  test("a record naming an unknown state is refused") {
    val good = JobCodecs.jobRecord.encode(JobRecord.pending(JobId("j"), TaskName("t")))
    val parts = good.split("\\|", -1)
    val broken = parts.updated(2, java.util.Base64.getEncoder.encodeToString("invented".getBytes)).mkString("|")
    assert(JobCodecs.jobRecord.decode(broken).isLeft)
  }

  test("identities, stamps and revocations round-trip") {
    assertEquals(JobCodecs.jobId.decode(JobCodecs.jobId.encode(JobId("j"))), Right(JobId("j")))
    assertEquals(JobCodecs.jobId.decode(""), Left(kots.cache.CodecError("an empty job identity")))
    val stamp = Stamp("group", "g|1")
    assertEquals(JobCodecs.stamp.decode(JobCodecs.stamp.encode(stamp)), Right(stamp))
    assertEquals(JobCodecs.revocation.decode("true"), Right(Revocation(terminate = true)))
    assert(JobCodecs.revocation.decode("maybe").isLeft)
  }
}
