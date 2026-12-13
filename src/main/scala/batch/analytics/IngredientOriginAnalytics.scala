
package batch.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object IngredientOriginAnalytics {

  // Get HARAM and SUSPECT ingredients
  private def flaggedIngredients(products: DataFrame): DataFrame = {
    import products.sparkSession.implicits._

    val haram = products.select(
      $"barcode", $"countries_tags", explode($"ingredients_haram").as("name")
    ).withColumn("kind", lit("haram"))

    val suspect = products.select(
      $"barcode", $"countries_tags", explode($"ingredients_suspect").as("name")
    ).withColumn("kind", lit("suspect"))

    haram.unionByName(suspect)
      .withColumn("name", lower(trim($"name")))
      .filter($"name".isNotNull && $"name" =!= "")
      .dropDuplicates("barcode", "kind", "name")
  }

  // Get ingredient origins from knowledge base
  private def origins(knowledgeBase: DataFrame): DataFrame = {
    import knowledgeBase.sparkSession.implicits._

    knowledgeBase.select(
      lower(trim($"ingredient_name")).as("name"), coalesce($"origin", lit("unknown")).as("origin")
    ).dropDuplicates("name")
  }

  // Count ingredients by origin
  def byOrigin(products: DataFrame, knowledgeBase: DataFrame): DataFrame = {
    import products.sparkSession.implicits._

    val data = flaggedIngredients(products)
      .join(origins(knowledgeBase), Seq("name"), "left")
      .withColumn("origin", coalesce($"origin", lit("not in knowledge base")))

    data
      .groupBy("kind", "origin")
      .agg(
        count("*").as("mentions"),
        countDistinct("barcode").as("products"),
        countDistinct("name").as("distinct_ingredients")
      )
      .withColumn("mention_percentage", round($"mentions" * 100.0 / sum("mentions").over(Window.partitionBy("kind")), 2))
      .orderBy($"kind", desc("mentions"))
  }

  // Show HARAM ingredient origins in top countries
  def haramOriginByCountry(products: DataFrame, knowledgeBase: DataFrame, topCountries: Int = 10): DataFrame = {
    import products.sparkSession.implicits._

    val data = flaggedIngredients(products)
      .filter($"kind" === "haram")
      .join(origins(knowledgeBase), Seq("name"), "left")
      .withColumn("origin", coalesce($"origin", lit("not in knowledge base")))
      .select($"barcode", $"origin", explode($"countries_tags").as("country"))
      .filter($"country".isNotNull && $"country" =!= "")

    val topCountriesData = data
      .groupBy("country")
      .agg(countDistinct("barcode").as("haram_products"))
      .orderBy(desc("haram_products"), asc("country"))
      .limit(topCountries)

    data
      .join(topCountriesData, Seq("country"))
      .groupBy("country", "haram_products")
      .pivot("origin")
      .agg(countDistinct("barcode"))
      .na.fill(0)
      .orderBy(desc("haram_products"))
  }
}
