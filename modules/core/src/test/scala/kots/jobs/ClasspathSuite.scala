package kots.jobs

import munit.FunSuite

import scala.util.Try

class ClasspathSuite extends FunSuite {

  private def present(name: String): Boolean = Try(Class.forName(name, false, getClass.getClassLoader)).isSuccess

  test("the core classpath holds no streaming library") {
    assert(!present("fs2.Stream"), "fs2 is on the core classpath")
  }

  test("the core classpath holds no other effect system") {
    assert(!present("zio.ZIO"), "zio is on the core classpath")
  }

  test("a class on the classpath is found") {
    assert(present("cats.effect.IO"))
  }
}
