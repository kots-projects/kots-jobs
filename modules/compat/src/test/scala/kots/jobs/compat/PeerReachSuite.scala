package kots.jobs.compat

import munit.FunSuite

/** The independent implementation is on the path, or every other case here
  * would pass by being unable to run. */
class PeerReachSuite extends FunSuite {

  test("the independent implementation is on the test path") {
    assert(Peer.jar.isDefined, "no celery4j jar was found beside this project")
    assert(Peer.present, "the peer's classes are not loadable")
  }

  test("its protocol writes a message this project can read") {
    val protocol = new io.celery4j.protocol.ProtocolV2()
    val task = new io.celery4j.protocol.Task(
      "cross-1",
      "proj.compat.add",
      java.util.List.of(2: Integer, 3: Integer),
      java.util.Map.of[String, Object](),
    )
    val message = protocol.message(task, "compat")
    assertEquals(message.task(), "proj.compat.add")
    assertEquals(message.id(), "cross-1")
    assert(message.body().nonEmpty, "the peer wrote an empty body")
  }
}
