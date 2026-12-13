package batch

import org.apache.spark.sql.SparkSession

object SparkSessionProvider {

  def createSparkSession():SparkSession={
   val spark=SparkSession.builder().appName(BatchConfig.appName)
     .master(BatchConfig.master).config("spark.sql.shuffle.partitions", BatchConfig.shufflePartitions)
      .config("spark.ui.enabled", "false")
     .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark
  }
}
