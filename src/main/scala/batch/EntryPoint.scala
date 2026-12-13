package batch

import batch.analytics._
import org.apache.spark.sql.DataFrame
import org.apache.spark.storage.StorageLevel
import org.apache.spark.sql.functions._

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

//      show("Classification", ClassificationDistribution.analyze(products, totalProducts))
//      show("Brands", BrandAnalytics.analyze(products))
//      show("Countries", CountryAnalytics.analyze(products))
//      show("Flagged ingredients", FlaggedIngredientsAnalytics.analyze(products, totalProducts))
//      show("Unknown ingredients", UnknownIngredientsAnalytics.analyze(products, totalProducts))
//      show("Ingredient origins", IngredientOriginAnalytics.byOrigin(products, knowledgeBase), 100)
//      show("HARAM origin by country",
//        IngredientOriginAnalytics.haramOriginByCountry(products, knowledgeBase, topCountries = 10))

      val brands = BrandAnalytics.analyze(products)
      val countries = CountryAnalytics.analyze(products)
      val flagged = FlaggedIngredientsAnalytics.analyze(products, totalProducts)
      val origin = IngredientOriginAnalytics.byOrigin(products, knowledgeBase)
      val originByCountry = IngredientOriginAnalytics.haramOriginByCountry(products, knowledgeBase, topCountries = 10)


      show("Brands", brands)
      show("Countries", countries)
      show("Flagged ingredients", flagged)
      show("Ingredient origins", origin, 100)
      show("HARAM origin by country", originByCountry)

      ElasticsearchWriter.save(brands, "brands", "brand")
      ElasticsearchWriter.save(countries, "countries", "country")
      ElasticsearchWriter.save(flagged.withColumnRenamed("product_count", "ingredient_products"), "flagged_ingredients", "classification", "ingredient")
      ElasticsearchWriter.save(origin.withColumnRenamed("products", "origin_products"), "ingredient_origin", "kind", "origin")
      ElasticsearchWriter.save(originByCountry.unpivot(Array(col("country"), col("haram_products")), "origin", "origin_products").filter(col("origin_products") > 0), "haram_origin_country", "country", "origin")

      val executionTime = (System.nanoTime() - startTime) / 1e9
      println(f"\nProducts: $totalProducts | Execution time: $executionTime%.2f s")
    } finally {
      spark.stop()
    }
  }
}