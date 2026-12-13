package batch.analytics

import batch.BatchConfig
import org.apache.spark.sql.{DataFrame, SparkSession}

object ElasticsearchReader {

  val format = "org.elasticsearch.spark.sql"

  val connection: Map[String, String] = Map(
    "es.nodes" -> BatchConfig.elasticsearchHost,
    "es.port" -> BatchConfig.elasticsearchPort,
    "es.nodes.wan.only" -> "true"
  )

  private def read(spark: SparkSession, index: String, options: Map[String, String]): DataFrame =
    spark.read.format(format).options(connection ++ options).load(index)

  def readProducts(spark: SparkSession, indexName: String = BatchConfig.productsIndex): DataFrame =
    read(spark, indexName, Map(
      "es.read.field.include" -> BatchConfig.productFields,
      "es.read.field.as.array.include" -> BatchConfig.productArrayFields,
      "es.input.max.docs.per.partition" -> BatchConfig.docsPerPartition,
      "es.scroll.size" -> BatchConfig.scrollSize
    ))

  def readKnowledgeBase(spark: SparkSession, indexName: String = BatchConfig.knowledgeBaseIndex): DataFrame =
    read(spark, indexName, Map(
      "es.read.field.include" -> "ingredient_name,origin"
    ))
}