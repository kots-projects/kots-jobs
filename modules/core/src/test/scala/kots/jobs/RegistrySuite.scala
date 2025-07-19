package kots.jobs

import cats.effect.IO
import cats.syntax.all._
import munit.CatsEffectSuite

class RegistrySuite extends CatsEffectSuite {

  private val echo: Task[IO, String, String] =
    Task.of(TaskName("echo"), Codecs.text, Codecs.text)(IO.pure)

  test("a registered task resolves under its own name") {
    val registry = Registry.empty[IO].register(echo)
    assertEquals(registry.lookup(TaskName("echo")).map(_.name), Some(TaskName("echo")))
    assertEquals(registry.names, Set(TaskName("echo")))
  }

  test("an unregistered name resolves to nothing") {
    assertEquals(Registry.empty[IO].lookup(TaskName("absent")), None)
  }

  test("registering the same name twice keeps the later task") {
    val shout: Task[IO, String, String] =
      Task.of(TaskName("echo"), Codecs.text, Codecs.text)(value => IO.pure(value.toUpperCase))
    val registry = Registry.empty[IO].register(echo).register(shout)
    registry
      .lookup(TaskName("echo"))
      .traverse(_.apply(Codecs.text.encode("one")))
      .map(out => assertEquals(out.flatMap(Codecs.text.decode(_).toOption), Some("ONE")))
  }

  test("arguments that do not parse fail before the task runs") {
    val double: Task[IO, Int, Int] =
      Task.of(TaskName("double"), Codecs.number, Codecs.number)(n => IO.pure(n * 2))
    Registry
      .empty[IO]
      .register(double)
      .lookup(TaskName("double"))
      .traverse(_.apply(Codecs.text.encode("not a number")).attempt)
      .map(out => assertEquals(out.map(_.left.map(_.getClass)), Some(Left(classOf[JobFailure.Undecodable]))))
  }
}
