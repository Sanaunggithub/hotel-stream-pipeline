ThisBuild / organization := "dev.hotelstream"

val commonSettings = Seq(
  scalaVersion := "2.13.16",
  scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint"),
  libraryDependencies += "org.scalameta" %% "munit" % "1.0.4" % Test,
  testFrameworks += new TestFramework("munit.Framework")
)

val assemblySettings = Seq(
  assembly / assemblyMergeStrategy := {
    case PathList("META-INF", "services", _*) => MergeStrategy.concat
    case PathList("META-INF", _*)             => MergeStrategy.discard
    case "module-info.class"                  => MergeStrategy.discard
    case "reference.conf"                     => MergeStrategy.concat
    case "LICENSE" | "NOTICE" | "LICENSE.txt" | "NOTICE.txt" => MergeStrategy.discard
    case x =>
      val old = (assembly / assemblyMergeStrategy).value
      old(x)
  }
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
    assemblySettings,
    libraryDependencies ++= Seq(
      "org.apache.kafka" % "kafka-clients"   % "3.9.1",
      "ch.qos.logback"   % "logback-classic" % "1.5.18"
    ),
    assembly / mainClass       := Some("dev.hotelstream.generator.Main"),
    assembly / assemblyJarName := "generator.jar"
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