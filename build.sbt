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
  .aggregate(core, mem, bound)

lazy val core = project
  .in(file("modules/core"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-core")
  .settings(libraryDependencies ++= Seq(messagingCore, cacheCore, cacheMem % Test))

lazy val mem = project
  .in(file("modules/mem"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-mem")
  .settings(libraryDependencies ++= Seq(messagingMem, cacheMem))
  .dependsOn(core % "compile->compile;test->test")

lazy val bound = project
  .in(file("modules/bound"))
  .settings(commonSettings)
  .settings(name := "kots-jobs-bound")
  .settings(libraryDependencies ++= Seq(messagingAmqp, cacheRedis))
  .settings(Test / fork := true, Test / parallelExecution := false)
  .dependsOn(core % "compile->compile;test->test")

