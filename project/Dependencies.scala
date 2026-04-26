import sbt.*

object Dependencies {

  val catsCore = "org.typelevel" %% "cats-core" % "2.13.0"
  val catsEffect = "org.typelevel" %% "cats-effect" % "3.7.1"
  val munitCatsEffect = "org.typelevel" %% "munit-cats-effect" % "2.1.0" % Test
  val catsEffectTestkit = "org.typelevel" %% "cats-effect-testkit" % "3.7.1" % Test
  val catsLaws = "org.typelevel" %% "cats-laws" % "2.13.0" % Test
  val disciplineMunit = "org.typelevel" %% "discipline-munit" % "2.0.0" % Test

  val messagingVersion = "0.3.0"
  val cacheVersion = "0.2.2"

  val messagingCore = "io.github.kots-projects.messaging" %% "kots-messaging-core" % messagingVersion
  val messagingMem = "io.github.kots-projects.messaging" %% "kots-messaging-mem" % messagingVersion
  val cacheCore = "io.github.kots-projects.cache" %% "kots-cache-core" % cacheVersion
  val cacheMem = "io.github.kots-projects.cache" %% "kots-cache-mem" % cacheVersion
  val cacheRedis = "io.github.kots-projects.cache" %% "kots-cache-redis" % cacheVersion
  val messagingAmqp = "io.github.kots-projects.messaging" %% "kots-messaging-amqp" % messagingVersion

  val http4sVersion = "0.23.30"
  val http4sServer = "org.http4s" %% "http4s-ember-server" % http4sVersion
  val http4sDsl = "org.http4s" %% "http4s-dsl" % http4sVersion
  val http4sClient = "org.http4s" %% "http4s-ember-client" % http4sVersion % Test
  val circeCore = "io.circe" %% "circe-core" % "0.14.16"
  val circeParser = "io.circe" %% "circe-parser" % "0.14.16"

  // The independent implementation this project proves its wire format
  // against, and the one library its protocol code needs at run time.
  val jacksonDatabind = "com.fasterxml.jackson.core" % "jackson-databind" % "2.17.2"

  val fs2Core = "co.fs2" %% "fs2-core" % "3.14.0"
  val zio = "dev.zio" %% "zio" % "2.1.26" % Test
  val zioInteropCats = "dev.zio" %% "zio-interop-cats" % "23.1.0.13" % Test

  val prometheusCore = "io.prometheus" % "prometheus-metrics-core" % "1.9.0"
  val prometheusHttpServer =
    "io.prometheus" % "prometheus-metrics-exporter-httpserver" % "1.9.0"
  val oauth2Jose = "io.github.kots-projects.oauth2" %% "kots-oauth2-jose" % "0.1.1"

  val scala213 = "2.13.18"
  val scala3 = "3.3.8"

  val common = Seq(catsCore, catsEffect, munitCatsEffect, catsEffectTestkit)
}
