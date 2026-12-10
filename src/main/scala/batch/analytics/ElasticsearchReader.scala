package batch.analytics

import org.apache.spark.sql.{DataFrame, SparkSession}

object ElasticsearchReader {

  def readProducts(spark:SparkSession):DataFrame={
    spark.read.format("elasticsearch")
      .options(Map(
        "es.nodes" -> "127.0.0.1",
        "es.port" -> "9200",
        "es.nodes.wan.only" -> "true"
      )).load()
  }

}
