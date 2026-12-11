package batch

/** Runtime configuration for the Spark batch application. */
object BatchConfig {
  private def env(name: String, default: String): String =
    sys.env.get(name).map(_.trim).filter(_.nonEmpty).getOrElse(default)

  val appName: String = env("BATCH_APP_NAME", "HalalLens batch analytics")
  val master: String = env("SPARK_MASTER", "local[*]")
  val shufflePartitions: String = env("SPARK_SHUFFLE_PARTITIONS", "4")

  val elasticsearchHost: String = env("ES_HOST", "127.0.0.1")
  val elasticsearchPort: String = env("ES_PORT", "9200")
  val productsIndex: String = env("ES_PRODUCTS_INDEX", "products-v5")
}
