package kots.jobs.compat

import java.io.File

/** Where the independent implementation is, and whether it is there. */
object Peer {

  /** The forked test runs from its own module, so the sibling is found by
    * walking up rather than by guessing a depth. */
  val jar: Option[File] =
    Iterator
      .iterate(new File(".").getCanonicalFile)(_.getParentFile)
      .takeWhile(_ != null)
      .take(6)
      .map(new File(_, "celery4j/target/celery4j-1.0.0.jar"))
      .find(_.exists)

  def present: Boolean =
    try {
      Class.forName("io.celery4j.protocol.ProtocolV2")
      true
    } catch { case _: ClassNotFoundException => false }
}
