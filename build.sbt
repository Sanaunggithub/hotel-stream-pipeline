ThisBuild / organization := "dev.hotelstream"

val commonSettings = Seq(
  scalaVersion := "2.13.16",
  scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint"),
  libraryDependencies += "org.scalameta" %% "munit" % "1.0.4" % Test,
  testFrameworks += new TestFramework("munit.Framework")
)

lazy val common = project
  .in(file("common"))
  .settings(
    commonSettings,
    libraryDependencies += "com.lihaoyi" %% "upickle" % "4.4.3"
  )

lazy val generator = project
  .in(file("generator"))
  .dependsOn(common)
  .settings(
    commonSettings,
    libraryDependencies ++= Seq(
      "org.apache.kafka" % "kafka-clients" % "3.9.1",
      "ch.qos.logback" % "logback-classic" % "1.5.18"
    ),
    assembly / mainClass := Some("dev.hotelstream.generator.Main"),
    assembly / assemblyJarName := "generator.jar",
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "services", _ @ _*) => MergeStrategy.concat
      case PathList("META-INF", _ @ _*)             => MergeStrategy.discard
      case _                                        => MergeStrategy.deduplicate
    }
  )

lazy val streaming = project
  .in(file("streaming"))
  .dependsOn(common)
  .settings(commonSettings)

lazy val api = project
  .in(file("api"))
  .dependsOn(common)
  .settings(commonSettings)

lazy val root = project
  .in(file("."))
  .aggregate(common, generator, streaming, api)
  .settings(commonSettings)
