import Dependencies.*

lazy val commonSettings = Seq(
  organization := "kots.jobs",
  version := "0.1.0-SNAPSHOT",
  scalaVersion := scala213,
  crossScalaVersions := Seq(scala213, scala3),
  libraryDependencies ++= common,
  Compile / compile / scalacOptions ++= ScalacOptions.forVersion(scalaVersion.value),
  Test / publishArtifact := false,
  coverageMinimumStmtTotal := 85,
  coverageFailOnMinimum := true,
)

lazy val root = (project in file("."))
  .settings(commonSettings)
  .settings(name := "kots-jobs", publish / skip := true)
  .aggregate(
    core,
    mem,
    bound,
    prometheus,
    security,
    http,
    stream,
    interop,
    protocol,
    bench,
    json,
    compat,
  )

lazy val core = project
  .in(file("modules/core"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-core")
  .settings(libraryDependencies ++= Seq(messagingCore, cacheCore, cacheMem % Test, messagingMem % Test))

lazy val mem = project
  .in(file("modules/mem"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-mem")
  .settings(libraryDependencies ++= Seq(messagingMem, cacheMem))
  .dependsOn(core % "compile->compile;test->test")

lazy val bench = project
  .in(file("modules/bench"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-bench", publish / skip := true)
  .settings(coverageMinimumStmtTotal := 0, coverageFailOnMinimum := false)
  .dependsOn(core, mem)

lazy val compat = project
  .in(file("modules/compat"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-compat", publish / skip := true)
  .settings(coverageMinimumStmtTotal := 0, coverageFailOnMinimum := false)
  .settings(resolvers += Resolver.mavenLocal)
  .settings(libraryDependencies ++= Seq(messagingAmqp, jacksonDatabind % Test))
  // The independent implementation, read from the sibling directory the way
  // ADR-02 reads the others. It is not published anywhere this build can
  // resolve, so it is taken as a file.
  .settings(
    Test / unmanagedJars ++= {
      val jar = baseDirectory.value / ".." / ".." / ".." / "celery4j" / "target" / "celery4j-1.0.0.jar"
      if (jar.exists) Seq(Attributed.blank(jar)) else Seq.empty
    }
  )
  .settings(Test / fork := true, Test / parallelExecution := false)
  .dependsOn(core % "compile->compile;test->test", protocol, json, mem % "test->compile")

lazy val json = project
  .in(file("modules/json"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-json")
  .settings(libraryDependencies ++= Seq(circeCore, circeParser))
  .dependsOn(core % "compile->compile;test->test", mem % "test->compile")

lazy val protocol = project
  .in(file("modules/protocol"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-protocol")
  .settings(libraryDependencies ++= Seq(circeCore, circeParser))
  .dependsOn(core % "compile->compile;test->test", mem % "test->compile")

lazy val stream = project
  .in(file("modules/stream"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-stream")
  .settings(libraryDependencies += fs2Core)
  .dependsOn(core % "compile->compile;test->test", mem % "test->compile")

lazy val interop = project
  .in(file("modules/interop"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-interop")
  .settings(libraryDependencies ++= Seq(zio, zioInteropCats))
  .dependsOn(core % "compile->compile;test->test", mem % "test->compile")

lazy val http = project
  .in(file("modules/http"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-http")
  .settings(libraryDependencies ++= Seq(http4sServer, http4sDsl, circeCore, oauth2Jose, http4sClient))
  .settings(Test / fork := true, Test / parallelExecution := false)
  .dependsOn(core % "compile->compile;test->test", mem % "test->compile", security)

lazy val security = project
  .in(file("modules/security"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-security")
  .settings(libraryDependencies += oauth2Jose)
  .dependsOn(core % "compile->compile;test->test", mem % "test->compile")

lazy val prometheus = project
  .in(file("modules/prometheus"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-prometheus")
  .settings(libraryDependencies ++= Seq(prometheusCore, prometheusHttpServer))
  .settings(Test / fork := true, Test / parallelExecution := false)
  .dependsOn(core % "compile->compile;test->test", mem % "test->compile")

lazy val bound = project
  .in(file("modules/bound"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-bound")
  .settings(libraryDependencies ++= Seq(messagingAmqp, cacheRedis))
  .settings(Test / fork := true, Test / parallelExecution := false)
  // One suite restarts the broker the others are connected to, so each runs
  // in its own process, one after another (R-46).
  .settings(
    Test / testGrouping := (Test / definedTests).value.map { test =>
      Tests.Group(
        name = test.name,
        tests = Seq(test),
        runPolicy = Tests.SubProcess((Test / forkOptions).value),
      )
    }
  )
  .dependsOn(core % "compile->compile;test->test")

