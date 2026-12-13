package batch.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._


object FlaggedIngredientsAnalytics {

  def analyze(products:DataFrame,totalProducts: Long, topN: Int = 5):DataFrame={
    import products.sparkSession.implicits._

    val perProduct=products
      .select($"barcode", explode($"flagged_ingredients").as("flagged_ingredient"))
      .select(
        $"barcode", lower(trim($"flagged_ingredient.name")).as("ingredient"),
        $"flagged_ingredient.classification".as("classification")
      )
      .filter($"ingredient".isNotNull && $"ingredient" =!= "")
      .distinct()

    val ranking = Window.partitionBy("classification")
      .orderBy(desc("product_count"), asc("ingredient"))

    perProduct
      .groupBy("classification", "ingredient")
      .agg(count("*").as("product_count"))
      .withColumn("rank", row_number().over(ranking))
      .filter($"rank" <= topN)
      .withColumn("product_percentage", round($"product_count" * 100.0 / totalProducts, 2))
      .orderBy(asc("classification"), asc("rank"))

  }
}
