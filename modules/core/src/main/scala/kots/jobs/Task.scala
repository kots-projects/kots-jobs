package kots.jobs

import cats.MonadThrow
import cats.syntax.all._
import kots.messaging.Codec

/** Named unit of work, with the codecs that carry its argument and result. */
trait Task[F[_], A, B] { self =>
  def name: TaskName
  def args: Codec[A]
  def result: Codec[B]
  def run(value: A): F[B]

  /** The options this task is submitted under unless a caller says otherwise. */
  def options: JobOptions = JobOptions.default

  /** What this task writes its arguments in and will read them back from. */
  def contentType: ContentType = ContentType.default

  /** Whether a failure of this kind is worth offering the job again for. */
  def retryable(error: Throwable): Boolean = true

  /** Whether a failure of this kind is one this task expects, so a monitor
    * need not treat it as something gone wrong. The reference calls these
    * a task's `throws`. */
  def expected(error: Throwable): Boolean = false

  /** The same task seen as bytes, which is how a worker resolves it. */
  final def erased(implicit F: MonadThrow[F]): ErasedTask[F] =
    new ErasedTask[F] {
      val name: TaskName = self.name

      override def retryable(error: Throwable): Boolean = self.retryable(error)

      override def expected(error: Throwable): Boolean = self.expected(error)

      override val contentType: ContentType = self.contentType

      def prepare(payload: Array[Byte]): Either[JobFailure, F[Array[Byte]]] =
        self.args
          .decode(payload)
          .leftMap[JobFailure](_ => JobFailure.Undecodable(self.name))
          .map(value => self.run(value).map(self.result.encode))
    }
}

object Task {

  /** Builds a task from its name, its codecs and the effect it runs. */
  def of[F[_], A, B](taskName: TaskName, argument: Codec[A], produced: Codec[B])(
    effect: A => F[B]
  ): Task[F, A, B] =
    retrying(taskName, argument, produced, _ => true)(effect)

  /** The same, stating which failures are worth another attempt. */
  def retrying[F[_], A, B](
    taskName: TaskName,
    argument: Codec[A],
    produced: Codec[B],
    again: Throwable => Boolean,
  )(effect: A => F[B]): Task[F, A, B] =
    expecting(taskName, argument, produced, again, _ => false)(effect)

  /** The same, also stating which failures this task expects. */
  def expecting[F[_], A, B](
    taskName: TaskName,
    argument: Codec[A],
    produced: Codec[B],
    again: Throwable => Boolean,
    foreseen: Throwable => Boolean,
  )(effect: A => F[B]): Task[F, A, B] =
    new Task[F, A, B] {
      val name: TaskName = taskName
      val args: Codec[A] = argument
      val result: Codec[B] = produced
      override def retryable(error: Throwable): Boolean = again(error)
      override def expected(error: Throwable): Boolean = foreseen(error)
      def run(value: A): F[B] = effect(value)
    }
}

/** A task whose argument and result are bytes, so many can share a registry. */
trait ErasedTask[F[_]] {
  def name: TaskName

  /** Whether a failure of this kind is one this task expects. */
  def expected(error: Throwable): Boolean = false

  /** What this task reads its arguments from. */
  def contentType: ContentType = ContentType.default

  /** Whether arguments written this way are ones this task will read. */
  def accepts(offered: ContentType): Boolean = offered == contentType

  /** Whether a failure of this kind is worth offering the job again for. */
  def retryable(error: Throwable): Boolean = true

  /** Parses the arguments, giving back the work still to be done. */
  def prepare(payload: Array[Byte]): Either[JobFailure, F[Array[Byte]]]

  /** Parses and runs in one step, for a caller that settles neither apart. */
  final def apply(payload: Array[Byte])(implicit F: MonadThrow[F]): F[Array[Byte]] =
    F.fromEither(prepare(payload)).flatten
}
