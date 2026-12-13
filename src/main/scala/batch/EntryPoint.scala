package batch

import batch.analytics._
import org.apache.spark.sql.DataFrame
import org.apache.spark.storage.StorageLevel

object EntryPoint {

  def main(args: Array[String]): Unit = {
    val spark = SparkSessionProvider.createSparkSession()

    try {
      val indexName = args.headOption.map(_.trim).filter(_.nonEmpty)
        .getOrElse(BatchConfig.productsIndex)

      println(s"HalalLens Spark Batch | index: $indexName")
      val startTime = System.nanoTime()

      // Read products once, keep them for every analysis.
      val products = ElasticsearchReader.readProducts(spark, indexName)
        .persist(StorageLevel.MEMORY_AND_DISK)
      val totalProducts = products.count()


      val knowledgeBase = ElasticsearchReader.readKnowledgeBase(spark).cache()

      def show(section: String, df: DataFrame, rows: Int = 20): Unit = {
        println(s"\n== $section")
        df.show(rows, truncate = false)
      }

      products.printSchema()

      show("Classification", ClassificationDistribution.analyze(products, totalProducts))
      show("Brands", BrandAnalytics.analyze(products))
      show("Countries", CountryAnalytics.analyze(products))
      show("Flagged ingredients", FlaggedIngredientsAnalytics.analyze(products, totalProducts))
      show("Unknown ingredients", UnknownIngredientsAnalytics.analyze(products, totalProducts))
      show("Ingredient origins", IngredientOriginAnalytics.byOrigin(products, knowledgeBase), 100)
      show("HARAM origin by country",
        IngredientOriginAnalytics.haramOriginByCountry(products, knowledgeBase, topCountries = 10))

      val executionTime = (System.nanoTime() - startTime) / 1e9
      println(f"\nProducts: $totalProducts | Execution time: $executionTime%.2f s")
    } finally {
      spark.stop()
    }
  }
}