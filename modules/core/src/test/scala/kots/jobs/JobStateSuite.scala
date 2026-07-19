package kots.jobs

import munit.FunSuite

class JobStateSuite extends FunSuite {

  private val order: List[JobState] = List(
    JobState.Success,
    JobState.Failure,
    JobState.Revoked,
    JobState.Started,
    JobState.Received,
    JobState.Rejected,
    JobState.Retry,
    JobState.Pending,
  )

  test("states rank in the order the reference gives them") {
    assertEquals(order.map(_.precedence), order.map(_.precedence).sorted)
    assertEquals(order.map(_.precedence).distinct.size, order.size)
  }

  test("a state supersedes every state ranked below it") {
    order.zipWithIndex.foreach { case (higher, index) =>
      order.drop(index + 1).foreach { lower =>
        assert(higher.supersedes(lower), s"${higher.name} should supersede ${lower.name}")
        assert(!lower.supersedes(higher), s"${lower.name} should not supersede ${higher.name}")
      }
    }
  }

  test("a state supersedes itself, so a repeated write is not refused") {
    order.foreach(state => assert(state.supersedes(state)))
  }

  test("only finished states read as ready") {
    assertEquals(order.filter(_.ready).toSet, Set[JobState](JobState.Success, JobState.Failure, JobState.Revoked))
  }

  test("every state is found under its own name and nothing else is") {
    JobState.all.foreach(state => assertEquals(JobState.byName(state.name), Some(state)))
    assertEquals(JobState.byName("invented"), None)
  }
}
