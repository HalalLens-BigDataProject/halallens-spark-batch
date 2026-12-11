package batch.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._



object BrandAnalytics {
  def analyze(products:DataFrame):DataFrame={
    import products.sparkSession.implicits._

    val brandsStatistics=products
      .filter($"brand".isNotNull && trim($"brand")=!="")
      .groupBy("brand").agg(
        count("*").as("product_count")
      ).orderBy(desc("product_count"))

    brandsStatistics
  }

}
