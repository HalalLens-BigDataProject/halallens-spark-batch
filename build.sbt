
ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.13.18"

lazy val sparkVersion = "3.4.4"

lazy val root = (project in file("."))
  .settings(
    name := "halallens-spark-batch",

    libraryDependencies ++= Seq(
      // Apache Spark SQL
      "org.apache.spark" %% "spark-sql" % sparkVersion,

      // Elasticsearch Spark Connector
      "org.elasticsearch" % "elasticsearch-spark-30_2.13" % "8.13.4"
    )
  )
