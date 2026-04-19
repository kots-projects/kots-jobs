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

  /** The same task seen as bytes, which is how a worker resolves it. */
  final def erased(implicit F: MonadThrow[F]): ErasedTask[F] =
    new ErasedTask[F] {
      val name: TaskName = self.name

      def apply(payload: Array[Byte]): F[Array[Byte]] =
        F.fromEither(self.args.decode(payload).leftMap(_ => JobFailure.Undecodable(self.name)))
          .flatMap(self.run)
          .map(self.result.encode)
    }
}

object Task {

  /** Builds a task from its name, its codecs and the effect it runs. */
  def of[F[_], A, B](taskName: TaskName, argument: Codec[A], produced: Codec[B])(
    effect: A => F[B]
  ): Task[F, A, B] =
    new Task[F, A, B] {
      val name: TaskName = taskName
      val args: Codec[A] = argument
      val result: Codec[B] = produced
      def run(value: A): F[B] = effect(value)
    }
}

/** A task whose argument and result are bytes, so many can share a registry. */
trait ErasedTask[F[_]] {
  def name: TaskName
  def apply(payload: Array[Byte]): F[Array[Byte]]
}
