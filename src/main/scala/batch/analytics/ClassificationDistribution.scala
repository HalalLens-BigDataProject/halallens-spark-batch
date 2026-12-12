package batch.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._


object ClassificationDistribution {

  def classify(products:DataFrame):DataFrame={
    import products.sparkSession.implicits._

    val totalProducts=products.count()

    val productClassification=products.groupBy("halal_status")
      .agg(count("*").as("product_count"))
      .withColumn("percentage",round(($"product_count"/totalProducts)*100,2))

    productClassification

  }
}
