package batch

object BatchConfig {
  private def env(name: String, default: String): String =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty).getOrElse(default)

  val appName: String = env("BATCH_APP_NAME", "HalalLens batch analytics")
  val master: String = env("SPARK_MASTER", "local[*]")
  val shufflePartitions: String = env("SPARK_SHUFFLE_PARTITIONS", "8")

  val elasticsearchHost: String = env("ES_HOST", "127.0.0.1")
  val elasticsearchPort: String = env("ES_PORT", "9200")
  val productsIndex: String = env("ES_PRODUCTS_INDEX", "products-v5")
  val knowledgeBaseIndex: String = env("ES_KNOWLEDGE_BASE_INDEX", "knowledge-base-v5")
  val insightsIndex: String = env("ES_INSIGHTS_INDEX", "batch-insights")

  /** Only the fields the analytics use are read from products-v5. */
  val productFields: String = env("ES_PRODUCT_FIELDS",
    "barcode,brand,halal_status,countries_tags,unknown_ingredients," +
      "ingredients_haram,ingredients_suspect," +
      "flagged_ingredients.name,flagged_ingredients.classification")

  /** Fields that hold arrays (flagged_ingredients is nested: already an array). */
  val productArrayFields: String = env("ES_PRODUCT_ARRAY_FIELDS",
    "countries_tags,unknown_ingredients,ingredients_haram,ingredients_suspect")

  /** 100,000 products / 20,000 -> 5 parallel read tasks. */
  val docsPerPartition: String = env("ES_DOCS_PER_PARTITION", "20000")
  val scrollSize: String = env("ES_SCROLL_SIZE", "5000")

}