package batch

import org.apache.spark.sql.SparkSession

object SparkSessionProvider {

  def createSparkSession():SparkSession={
   SparkSession.builder().appName("HalalLens batch analytics")
     .master("local[*]").config("spark.sql.shuffle.partitions", "4")
     .getOrCreate()
  }
}
