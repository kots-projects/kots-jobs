package kots.jobs.compat

import io.celery4j.protocol.Task
import io.celery4j.result.{Backend, TaskResult}
import io.celery4j.worker.{Job, Registry}

import java.util.Optional
import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters._

/** The peer's worker needs somewhere to put a result. Its own store needs a
  * client this build cannot resolve, so the cases give it one that keeps
  * what it is handed, through the peer's own result type. */
final class HeldBackend extends Backend {

  private val kept = new ConcurrentHashMap[String, TaskResult]()

  def store(result: TaskResult): Unit = {
    kept.put(result.id(), result)
    ()
  }

  def of(id: String): Optional[TaskResult] = Optional.ofNullable(kept.get(id))

  def close(): Unit = ()

  /** What the peer stored, as the text its own encoder writes. */
  def written(id: String): Option[String] =
    Option(kept.get(id)).map(result =>
      new String(
        new io.celery4j.result.JsonResults().encode(result),
        java.nio.charset.StandardCharsets.UTF_8,
      )
    )
}

/** The tasks both implementations agree exist, on the peer's side. */
object PeerWorker {

  /** Adds the numbers it is given, which is what the other side's task does. */
  val add: Job = (task: Task) =>
    task.args().asScala.toList.map {
      case n: java.lang.Number => n.longValue()
      case other => other.toString.toLong
    }.sum.asInstanceOf[Object]

  /** Doubles what it is given, for a chain's second step. */
  val double: Job = (task: Task) =>
    task.args().asScala.headOption
      .map {
        case n: java.lang.Number => n.longValue() * 2
        case other => other.toString.toLong * 2
      }
      .getOrElse(0L)
      .asInstanceOf[Object]

  /** Fails, so a failure can be watched crossing. */
  val refuses: Job = (_: Task) => throw new IllegalStateException("the peer refused this work")

  val registry: Registry = new Registry(
    Map[String, Job](
      "proj.compat.add" -> add,
      "proj.compat.double" -> double,
      "proj.compat.refuses" -> refuses,
    ).asJava
  )
}
