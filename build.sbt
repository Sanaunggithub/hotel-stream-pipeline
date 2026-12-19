ThisBuild / organization := "dev.hotelstream"

val commonSettings = Seq(
  scalaVersion := "2.13.16",
  scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint"),
  libraryDependencies += "org.scalameta" %% "munit" % "1.0.4" % Test,
  testFrameworks += new TestFramework("munit.Framework")
)

val sparkJavaOptions = Seq(
  "java.lang",
  "java.lang.invoke",
  "java.lang.reflect",
  "java.io",
  "java.net",
  "java.nio",
  "java.util",
  "java.util.concurrent",
  "java.util.concurrent.atomic",
  "sun.nio.ch",
  "sun.nio.cs",
  "sun.security.action",
  "sun.util.calendar"
).map(pkg => s"--add-opens=java.base/$pkg=ALL-UNNAMED")

val assemblySettings = Seq(
  assembly / assemblyMergeStrategy := {
    case PathList("META-INF", "services", _*)                                       => MergeStrategy.concat
    case PathList("META-INF", _*)                                                   => MergeStrategy.discard
    case path if path == "module-info.class" || path.endsWith("/module-info.class") => MergeStrategy.discard
    case "reference.conf"                                                           => MergeStrategy.concat
    case "LICENSE" | "NOTICE" | "LICENSE.txt" | "NOTICE.txt"                        => MergeStrategy.discard
    case path if path.endsWith(".proto")                                            => MergeStrategy.first
    case path if !path.contains("/") && path.endsWith(".properties")                => MergeStrategy.first
    case x                                                                          =>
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
      "org.apache.kafka" % "kafka-clients" % "3.9.1",
      "ch.qos.logback" % "logback-classic" % "1.5.18"
    ),
    assembly / mainClass := Some("dev.hotelstream.generator.Main"),
    assembly / assemblyJarName := "generator.jar"
  )

lazy val streaming = project
  .in(file("streaming"))
  .dependsOn(common)
  .settings(
    commonSettings,
    assemblySettings,
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "3.5.5",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.5",
      "com.datastax.spark" %% "spark-cassandra-connector" % "3.5.1"
    ),
    excludeDependencies += ExclusionRule("commons-logging", "commons-logging"),
    assembly / mainClass := Some("dev.hotelstream.streaming.Main"),
    assembly / assemblyJarName := "streaming.jar",
    Compile / run / fork := true,
    Compile / run / outputStrategy := Some(StdoutOutput),
    Test / fork := true,
    Test / parallelExecution := false,
    Compile / run / javaOptions ++= sparkJavaOptions,
    Test / javaOptions ++= sparkJavaOptions
  )

lazy val api = project
  .in(file("api"))
  .dependsOn(common)
  .settings(
    commonSettings,
    assemblySettings,
    libraryDependencies ++= Seq(
      "com.lihaoyi" %% "cask" % "0.10.2",
      "org.apache.cassandra" % "java-driver-core" % "4.19.0",
      "ch.qos.logback" % "logback-classic" % "1.5.18",
      "io.prometheus" % "prometheus-metrics-core" % "1.10.0",
      "io.prometheus" % "prometheus-metrics-exposition-formats" % "1.10.0",
      "io.prometheus" % "prometheus-metrics-instrumentation-jvm" % "1.10.0",
      "com.lihaoyi" %% "requests" % "0.9.3" % Test
    ),
    assembly / mainClass := Some("dev.hotelstream.api.Main"),
    assembly / assemblyJarName := "api.jar"
  )

lazy val integration = project
  .in(file("integration"))
  .dependsOn(generator, streaming, api)
  .settings(
    commonSettings,
    publish / skip := true,
    Test / fork := true,
    Test / javaOptions ++= sparkJavaOptions,
    Test / javaOptions += s"-Dhotelstream.schema=${((LocalRootProject / baseDirectory).value / "infra" / "cassandra" / "schema.cql").getAbsolutePath}",
    Test / parallelExecution := false,
    libraryDependencySchemes += "com.github.luben" % "zstd-jni" % VersionScheme.Always,
    libraryDependencies ++= Seq(
      "org.testcontainers" % "testcontainers-kafka" % "2.0.5" % Test,
      "org.testcontainers" % "testcontainers-cassandra" % "2.0.5" % Test,
      "com.lihaoyi" %% "requests" % "0.9.3" % Test
    )
  )

lazy val root = project
  .in(file("."))
  .aggregate(common, generator, streaming, api)
  .settings(commonSettings)
