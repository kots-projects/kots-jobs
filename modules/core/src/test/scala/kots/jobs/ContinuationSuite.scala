package kots.jobs

import munit.FunSuite

/** What a step keeps of itself on the way through a header. */
class ContinuationSuite extends FunSuite {

  test("a step round-trips its keywords") {
    val steps = List(
      Step(JobId("a"), TaskName("one"), None, ContentType.json, Some("""{"k":"v:1;2"}""")),
      Step(JobId("b"), TaskName("two"), None, ContentType.json),
    )
    assertEquals(Continuation.read(Continuation.write(steps)).map(_.keywords), steps.map(_.keywords))
  }

  test("a step written without keywords is still read") {
    val old = "YQ==:b25l::dGV4dA=="
    assertEquals(Continuation.read(old).map(_.keywords), List(None))
  }
}
