package batch.analytics

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object CountryAnalytics {
  def countStatus(status:String)={
    sum(when(col("halal_status")===status,1).otherwise(0))
  }

  def analyze(products:DataFrame):DataFrame={
    import products.sparkSession.implicits._

    val countryStatistics=products.select(
      explode($"countries_tags").as("country"),$"halal_status"
    ).filter(trim($"country")=!="" && $"country".isNotNull && $"country"=!= "en:world")
      .groupBy("country").agg(
        count("*").as("product_count"),
        countStatus("HALAL").as("halal_count"),
        countStatus("HARAM").as("haram_count"),
        countStatus("MUSHBOOH").as("mushbooh_count"),
        countStatus("NEEDS_VERIFICATION").as("needs_verification_count")
      ).withColumn("risk_count",$"haram_count"+$"mushbooh_count"+$"needs_verification_count")
//      .withColumn("risk_percentage",round(($"risk_count"/$"product_count")*100,2))
      .withColumn("halal_percentage", round(($"halal_count" / $"product_count") * 100, 2))
      .filter($"product_count" >= 20)
      .orderBy(desc("risk_count"))

    countryStatistics
  }


}
