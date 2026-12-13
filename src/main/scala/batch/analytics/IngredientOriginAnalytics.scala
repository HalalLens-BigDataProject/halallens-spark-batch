package batch.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object IngredientOriginAnalytics {

  // One kind of flagged ingredient (haram or suspect), one row per product + ingredient
  private def ingredientsOf(products: DataFrame, column: String, kind: String): DataFrame = {
    import products.sparkSession.implicits._

    products
      .select($"barcode", $"countries_tags", explode(array_distinct(col(column))).as("name"))
      .withColumn("name", lower(trim($"name")))
      .filter($"name".isNotNull && $"name" =!= "")
      .withColumn("kind", lit(kind))
  }

  // HARAM and SUSPECT ingredients
  private def flaggedIngredients(products: DataFrame): DataFrame =
    ingredientsOf(products, "ingredients_haram", "haram")
      .unionByName(ingredientsOf(products, "ingredients_suspect", "suspect"))
      .dropDuplicates("barcode", "kind", "name")

  // Ingredient origins from the knowledge base (small: broadcast it to every task)
  private def origins(knowledgeBase: DataFrame): DataFrame = {
    import knowledgeBase.sparkSession.implicits._

    broadcast(
      knowledgeBase.select(
        lower(trim($"ingredient_name")).as("name"),
        coalesce($"origin", lit("unknown")).as("origin")
      ).dropDuplicates("name")
    )
  }

  private def withOrigin(ingredients: DataFrame, knowledgeBase: DataFrame): DataFrame =
    ingredients
      .join(origins(knowledgeBase), Seq("name"), "left")
      .withColumn("origin", coalesce(col("origin"), lit("not in knowledge base")))

  // Count ingredients by origin
  def byOrigin(products: DataFrame, knowledgeBase: DataFrame): DataFrame = {
    import products.sparkSession.implicits._

    withOrigin(flaggedIngredients(products), knowledgeBase)
      .groupBy("kind", "origin")
      .agg(
        count("*").as("mentions"),
        countDistinct("barcode").as("products"),
        countDistinct("name").as("distinct_ingredients")
      )
      .withColumn("mention_percentage",
        round($"mentions" * 100.0 / sum("mentions").over(Window.partitionBy("kind")), 2))
      .orderBy($"kind", desc("mentions"))
  }

  // HARAM ingredient origins in the top countries
  def haramOriginByCountry(products: DataFrame, knowledgeBase: DataFrame, topCountries: Int = 10): DataFrame = {
    import products.sparkSession.implicits._

    // Only haram is needed here: no suspect explode, no union
    val haram = ingredientsOf(products, "ingredients_haram", "haram")
      .dropDuplicates("barcode", "name")

    val data = withOrigin(haram, knowledgeBase)
      .select($"barcode", $"origin", explode(array_distinct($"countries_tags")).as("country"))
      .withColumn("country", trim($"country"))
      .filter($"country".isNotNull && $"country" =!= "")
      .cache() // used twice: top countries + pivot

    val topCountriesData = data
      .groupBy("country")
      .agg(countDistinct("barcode").as("haram_products"))
      .orderBy(desc("haram_products"), asc("country"))
      .limit(topCountries)

    data
      .join(broadcast(topCountriesData), Seq("country"))
      .groupBy("country", "haram_products")
      .pivot("origin")
      .agg(countDistinct("barcode"))
      .na.fill(0)
      .orderBy(desc("haram_products"))
  }
}