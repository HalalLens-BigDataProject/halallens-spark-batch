package batch.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._


object ClassificationDistribution {

  def analyze(products:DataFrame, totalProducts: Long):DataFrame={
    import products.sparkSession.implicits._

    val productClassification=products.groupBy("halal_status")
      .agg(count("*").as("product_count"))
      .withColumn("percentage",round(($"product_count"/totalProducts)*100,2))

    productClassification

  }
}
