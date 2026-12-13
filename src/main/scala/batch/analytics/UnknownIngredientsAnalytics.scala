package batch.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object UnknownIngredientsAnalytics {

  def analyze(products:DataFrame,totalProducts: Long,topN:Int=20):DataFrame={
    import products.sparkSession.implicits._

      val unknownIngredientsStatistics=products.select(
          explode(array_distinct($"unknown_ingredients")).as("ingredient")
        )
        .filter($"ingredient".isNotNull && trim($"ingredient")=!="")
        .groupBy($"ingredient").agg(
          count("*").as("product_count")
        ).withColumn("product_percentage",round(($"product_count"/totalProducts)*100.0,2))
        .orderBy(desc("product_count"), asc("ingredient"))
        .limit(topN)

    unknownIngredientsStatistics
  }

}
