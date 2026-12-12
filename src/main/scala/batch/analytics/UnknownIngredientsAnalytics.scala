package batch.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object UnknownIngredientsAnalytics {

  def analyze(products:DataFrame,topN:Int=20):DataFrame={
    import products.sparkSession.implicits._

    val total=products.count()

      val unknownIngredientsStatistics=products.select(
          $"barcode", explode(array_distinct($"unknown_ingredients")).as("ingredient")
        )
        .filter($"ingredient".isNotNull && trim($"ingredient")=!="")
        .groupBy($"ingredient").agg(
          count("*").as("product_count")
        ).withColumn("product_percentage",round(($"product_count"/total)*100.0,2))
        .orderBy(desc("product_count"), asc("ingredient"))
        .limit(topN)

    unknownIngredientsStatistics
  }

}
