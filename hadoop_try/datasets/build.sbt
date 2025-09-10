name := "ETLPipeline"

version := "0.1"

scalaVersion := "2.12.15"   // Spark 3.3 works with Scala 2.12

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.3.0" % "provided",
  "org.apache.spark" %% "spark-sql"  % "3.3.0" % "provided"
)
