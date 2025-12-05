ThisBuild / version := "1.0.0"
ThisBuild / scalaVersion := "2.13.12"
ThisBuild / organization := "gov.lk.lankaid"

val sparkVersion = "3.5.0"
val kafkaVersion = "3.6.0"
val akkaVersion = "2.8.5"
val akkaHttpVersion = "10.5.3"
val deltaVersion = "3.0.0"
val circeVersion = "0.14.6"

lazy val commonSettings = Seq(
  libraryDependencies ++= Seq(
    "ch.qos.logback" % "logback-classic" % "1.4.14",
    "com.typesafe.scala-logging" %% "scala-logging" % "3.9.5",
    "org.scalatest" %% "scalatest" % "3.2.17" % Test,
    "org.scalatestplus" %% "mockito-4-6" % "3.2.15.0" % Test
  ),
  Test / fork := true,
  Test / javaOptions ++= Seq("-Xmx2g"),
  scalacOptions ++= Seq(
    "-deprecation",
    "-feature",
    "-unchecked",
    "-Xfatal-warnings",
    "-Ywarn-dead-code",
    "-Ywarn-numeric-widen"
  )
)

lazy val root = (project in file("."))
  .aggregate(core, ingestion, streaming, storage, api)
  .settings(
    name := "lankaid-analytics",
    publish := {},
    publishLocal := {}
  )

lazy val core = (project in file("modules/core"))
  .settings(
    commonSettings,
    name := "lankaid-core",
    libraryDependencies ++= Seq(
      "io.circe" %% "circe-core" % circeVersion,
      "io.circe" %% "circe-parser" % circeVersion,
      "io.circe" %% "circe-generic" % circeVersion,
      "joda-time" % "joda-time" % "2.12.5",
      "org.apache.commons" % "commons-crypto" % "1.1.0"
    )
  )

lazy val ingestion = (project in file("modules/ingestion"))
  .dependsOn(core)
  .settings(
    commonSettings,
    name := "lankaid-ingestion",
    libraryDependencies ++= Seq(
      "org.apache.kafka" % "kafka-clients" % kafkaVersion,
      "com.lightbend.akka" %% "akka-stream-alpakka-kafka" % "6.0.0",
      "com.typesafe.akka" %% "akka-stream" % akkaVersion,
      "com.typesafe.akka" %% "akka-http" % akkaHttpVersion
    )
  )

lazy val streaming = (project in file("modules/streaming"))
  .dependsOn(core)
  .settings(
    commonSettings,
    name := "lankaid-streaming",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % sparkVersion,
      "org.apache.spark" %% "spark-streaming" % sparkVersion,
      "org.apache.spark" %% "spark-sql" % sparkVersion,
      "org.apache.spark" %% "spark-streaming-kafka-0-10" % sparkVersion,
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
      "org.apache.spark" %% "spark-mllib" % sparkVersion
    )
  )

lazy val storage = (project in file("modules/storage"))
  .dependsOn(core)
  .settings(
    commonSettings,
    name := "lankaid-storage",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % sparkVersion,
      "io.delta" %% "delta-core" % deltaVersion,
      "io.delta" %% "delta-storage" % deltaVersion,
      "org.apache.hadoop" % "hadoop-client" % "3.3.6",
      "org.apache.hadoop" % "hadoop-aws" % "3.3.6",
      "com.amazonaws" % "aws-java-sdk-bundle" % "1.12.565"
    )
  )

lazy val api = (project in file("modules/api"))
  .dependsOn(core, storage)
  .settings(
    commonSettings,
    name := "lankaid-api",
    libraryDependencies ++= Seq(
      "com.typesafe.akka" %% "akka-http" % akkaHttpVersion,
      "com.typesafe.akka" %% "akka-stream" % akkaVersion,
      "com.typesafe.akka" %% "akka-actor-typed" % akkaVersion,
      "de.heikoseeberger" %% "akka-http-circe" % "1.40.0",
      "io.kamon" %% "kamon-bundle" % "2.6.1",
      "com.typesafe.akka" %% "akka-http-testkit" % akkaHttpVersion % Test
    )
  )

// Assembly plugin settings for creating fat JARs
assembly / assemblyMergeStrategy := {
  case "module-info.class" => MergeStrategy.discard
  case x if x.endsWith("/module-info.class") => MergeStrategy.discard
  case "META-INF/MANIFEST.MF" => MergeStrategy.discard
  case "META-INF/services/org.apache.spark.sql.sources.DataSourceRegister" => MergeStrategy.concat
  case "reference.conf" => MergeStrategy.concat
  case "application.conf" => MergeStrategy.concat
  case x if x.contains("META-INF") => MergeStrategy.discard
  case _ => MergeStrategy.first
}