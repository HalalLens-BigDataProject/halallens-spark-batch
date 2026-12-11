package batch.analytics

import batch.BatchConfig
import org.apache.spark.sql.{DataFrame, SparkSession}

object ElasticsearchReader {

  def readProducts(spark:SparkSession,indexName:BatchConfig.productsIndex):DataFrame={
    spark.read.format("org.elasticsearch.spark.sql")
      .options(Map(
        "es.nodes" -> BatchConfig.elasticsearchHost,
        "es.port" -> BatchConfig.elasticsearchPort,
        "es.nodes.wan.only" -> "true"
      )).load(indexName)
  }

}
