package kots.jobs.protocol

import io.circe.{Json, JsonObject}
import kots.jobs._

import java.nio.charset.StandardCharsets.UTF_8

/** The work a message names to run after itself: the rest of a chain, and
  * the handlers for its success and its failure.
  *
  * The chain is held in reverse: the step that runs next is the last one.
  * Both the reference implementation and the independent one pop from the
  * end, so a writer that keeps its own order sends the chain backwards. */
object Embedded {

  private val taskField = "task"
  private val argsField = "args"
  private val kwargsField = "kwargs"
  private val optionsField = "options"
  private val idField = "task_id"
  private val immutableField = "immutable"

  /** One step as the foreign format names a signature. */
  def signature(step: Step): Json =
    Json.obj(
      taskField -> Json.fromString(step.task.value),
      argsField -> step.args
        .map(bytes => new String(bytes, UTF_8))
        .flatMap(io.circe.parser.parse(_).toOption)
        .filter(_.isArray)
        .getOrElse(Json.arr()),
      kwargsField -> step.keywords
        .flatMap(io.circe.parser.parse(_).toOption)
        .filter(_.isObject)
        .getOrElse(Json.obj()),
      optionsField -> Json.obj(idField -> Json.fromString(step.id.value)),
      immutableField -> Json.fromBoolean(step.args.isDefined),
      "subtask_type" -> Json.Null,
    )

  /** The steps a list of signatures names, in the order they will run. */
  def steps(value: Option[Json], parent: JobId, reversed: Boolean): List[Step] =
    value
      .flatMap(_.asArray)
      .map(_.toList.flatMap(_.asObject))
      .getOrElse(Nil)
      .zipWithIndex
      .flatMap { case (held, index) => step(held, parent, index) }
      .pipe(read => if (reversed) read.reverse else read)

  private def step(held: JsonObject, parent: JobId, index: Int): Option[Step] =
    held(taskField).flatMap(_.asString).map { name =>
      val args = held(argsField).filter(_.isArray).filterNot(_.asArray.exists(_.isEmpty))
      val id = held(optionsField)
        .flatMap(_.asObject)
        .flatMap(_(idField))
        .flatMap(_.asString)
        .filter(_.nonEmpty)
        .getOrElse(s"${parent.value}-$index")
      Step(
        JobId(id),
        TaskName(name),
        args.map(_.noSpaces.getBytes(UTF_8)),
        TaskProtocolV2.contentType,
        held(kwargsField).filter(_.isObject).map(_.noSpaces).filter(_ != "{}"),
      )
    }

  /** A list of signatures, or nothing where there are none to name. */
  def listed(steps: List[Step]): Json =
    if (steps.isEmpty) Json.Null else Json.arr(steps.map(signature): _*)

  private implicit class Piped[A](private val self: A) {
    def pipe[B](f: A => B): B = f(self)
  }
}
