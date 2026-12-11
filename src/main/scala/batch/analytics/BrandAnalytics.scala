package batch.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._



object BrandAnalytics {

  def countStatus(status:String)={
    sum(when(col("halal_status")===status,1).otherwise(0))
  }
  def analyze(products:DataFrame):DataFrame={
    import products.sparkSession.implicits._

    val brandsStatistics=products
      .filter($"brand".isNotNull && trim($"brand")=!="")
      .groupBy("brand").agg(
        count("*").as("product_count"),
        countStatus("HALAL").as("lalal_count"),
        countStatus("HARAM").as("haram_count"),
        countStatus("MUSHBOOH").as("mushbooh_count"),
        countStatus("NEEDS_VERIFICATION").as("needs_verification_count")
      ).withColumn("risk_count",$"haram_count"+$"mushbooh_count"+$"needs_verification_count")
      .orderBy(desc("risk_count"))

    brandsStatistics
  }

}
