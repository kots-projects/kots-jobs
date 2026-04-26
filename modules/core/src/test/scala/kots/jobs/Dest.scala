package kots.jobs

import kots.messaging.Destination

/** A destination of a test name, failing the test on a bad one. */
object Dest {
  def of(name: String): Destination = Destination.parse(name).fold(error => throw new AssertionError(error.toString), identity)
}
