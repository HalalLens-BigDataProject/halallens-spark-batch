package batch.analytics

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths, StandardOpenOption}
import scala.jdk.CollectionConverters._

import batch.BatchConfig
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object ElasticsearchWriter {
  private val computedAt = java.time.Instant.now().toString

  // the file Yasmin imports; it is emptied once at the start of every run
  private val file = Paths.get("batch-results/data/batch-insights/part-00000.json")
  Files.createDirectories(file.getParent)
  Files.deleteIfExists(file)

  def save(df: DataFrame, analysis: String, keys: String*): Unit = {
    val docs = df.withColumn("analysis", lit(analysis))
      .withColumn("computed_at", lit(computedAt))
      .withColumn("source_index", lit(BatchConfig.productsIndex))
      .withColumn("doc_id", concat_ws("|", (lit(analysis) +: keys.map(col)): _*))

    docs.write.format(ElasticsearchReader.format)
      .options(ElasticsearchReader.connection)
      .option("es.mapping.id", "doc_id")
      .option("es.mapping.exclude", "doc_id")
      .mode("append")
      .save(BatchConfig.insightsIndex)

    Files.write(file, docs.drop("doc_id").toJSON.collect().toSeq.asJava, StandardCharsets.UTF_8,
      StandardOpenOption.CREATE, StandardOpenOption.APPEND)
  }
}