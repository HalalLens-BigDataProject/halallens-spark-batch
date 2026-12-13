# HalalLens Spark Batch

Spark batch job that reads the HalalLens product index from Elasticsearch and computes
dataset-wide insights: halal-status distribution, risky brands and countries, the most
common ingredients per classification, unknown ingredients, and the origin of
HARAM/SUSPECT ingredients.

Results are currently printed to the console. Nothing is written back to Elasticsearch.

## Stack

| Component | Version |
|---|---|
| Scala | 2.13 |
| Apache Spark (spark-sql) | 3.4.4 |
| Elasticsearch Spark connector | `elasticsearch-spark-30_2.13` 8.13.4 |
| sbt | see `project/build.properties` |

## Project structure

```
src/main/scala/batch/
├── BatchConfig.scala              # All settings, overridable by environment variables
├── SparkSessionProvider.scala     # Builds the SparkSession from BatchConfig
├── EntryPoint.scala               # main: reads data, runs every analysis, prints results
└── analytics/
    ├── ElasticsearchReader.scala          # Reads products and knowledge base from Elasticsearch
    ├── ClassificationDistribution.scala   # Products per halal_status
    ├── BrandAnalytics.scala               # Riskiest brands
    ├── CountryAnalytics.scala             # Riskiest countries
    ├── FlaggedIngredientsAnalytics.scala  # Top ingredients per classification
    ├── UnknownIngredientsAnalytics.scala  # Most common unknown ingredients
    └── IngredientOriginAnalytics.scala    # Origin of HARAM/SUSPECT ingredients
```

## Configuration

Every value has a default and can be changed with an environment variable:

| Variable | Default | Description |
|---|---|---|
| `BATCH_APP_NAME` | `HalalLens batch analytics` | Spark application name |
| `SPARK_MASTER` | `local[*]` | Spark master (all local cores by default) |
| `SPARK_SHUFFLE_PARTITIONS` | `8` | Partitions after shuffles (groupBy, join) |
| `ES_HOST` | `127.0.0.1` | Elasticsearch host |
| `ES_PORT` | `9200` | Elasticsearch port |
| `ES_PRODUCTS_INDEX` | `products-v5` | Products index |
| `ES_KNOWLEDGE_BASE_INDEX` | `knowledge-base-v5` | Ingredient knowledge base index |
| `ES_PRODUCT_FIELDS` | see `BatchConfig` | Fields read from the products index |
| `ES_PRODUCT_ARRAY_FIELDS` | see `BatchConfig` | Product fields read as arrays |
| `ES_DOCS_PER_PARTITION` | `20000` | Documents per read task (100,000 products -> 5 tasks) |
| `ES_SCROLL_SIZE` | `5000` | Documents per scroll request |

Example:

```bash
ES_HOST=10.0.0.5 SPARK_SHUFFLE_PARTITIONS=4 sbt run
```

## Input data

**products-v5**: only these fields are read:

| Field | Type | Used by |
|---|---|---|
| `barcode` | string | Ingredient origins (distinct products) |
| `brand` | string | Brands |
| `halal_status` | `HALAL` / `HARAM` / `MUSHBOOH` / `NEEDS_VERIFICATION` | Classification, brands, countries |
| `countries_tags` | array | Countries, HARAM origin by country |
| `ingredients_halal` | array | Top ingredients |
| `ingredients_haram` | array | Top ingredients, ingredient origins |
| `ingredients_suspect` | array | Top ingredients, ingredient origins |
| `ingredients_needs_verification` | array | Top ingredients |
| `unknown_ingredients` | array | Unknown ingredients |

**knowledge-base-v5**: only `ingredient_name` and `origin` are read.

## Analytics

All percentages are computed against the total number of products in the index,
which is counted once per run.

### 1. Classification distribution

`ClassificationDistribution.analyze(products, totalProducts)`

Number and share of products per `halal_status`.

| Column | Description |
|---|---|
| `halal_status` | Product classification |
| `product_count` | Products with this status |
| `percentage` | Share of all products (%) |

### 2. Brands

`BrandAnalytics.analyze(products, topN = 50)`

Brands ranked by how many of their products are not HALAL. Brand names are trimmed
before grouping.

| Column | Description |
|---|---|
| `brand` | Brand name |
| `product_count` | Products of the brand |
| `halal_count` / `haram_count` / `mushbooh_count` / `needs_verification_count` | Products per status |
| `risk_count` | `haram + mushbooh + needs_verification` |

Sorted by `risk_count`, then `product_count`.

### 3. Countries

`CountryAnalytics.analyze(products, minProducts = 20)`

The same counts as brands, per country (`countries_tags`). A product counts once per
country. `en:world` and countries with fewer than `minProducts` products are excluded.

Extra column: `halal_percentage`, the share of the country's products that are HALAL.

### 4. Top ingredients per classification

`FlaggedIngredientsAnalytics.analyze(products, totalProducts, topN = 5)`

The `topN` most common ingredients in each classification (HALAL, HARAM, MUSHBOOH,
NEEDS_VERIFICATION), read from the four `ingredients_*` arrays. An ingredient counts
once per product.

| Column | Description |
|---|---|
| `classification` | Classification of the ingredient |
| `ingredient` | Ingredient name (lowercase, trimmed) |
| `product_count` | Products containing it |
| `rank` | Rank inside its classification |
| `product_percentage` | Share of all products (%) |

### 5. Unknown ingredients

`UnknownIngredientsAnalytics.analyze(products, totalProducts, topN = 20)`

The most common ingredients that were not found in the knowledge base
(`unknown_ingredients`). Useful to decide what to add to the knowledge base next.

Columns: `ingredient`, `product_count`, `product_percentage`.

### 6. Ingredient origins

`IngredientOriginAnalytics.byOrigin(products, knowledgeBase)`

HARAM and SUSPECT ingredients joined with the knowledge base to find their origin
(e.g. animal, plant). Ingredients missing from the knowledge base get the origin
`not in knowledge base`.

| Column | Description |
|---|---|
| `kind` | `haram` or `suspect` |
| `origin` | Origin from the knowledge base |
| `mentions` | Product-ingredient pairs |
| `products` | Distinct products |
| `distinct_ingredients` | Distinct ingredient names |
| `mention_percentage` | Share of mentions within the same `kind` (%) |

### 7. HARAM origin by country

`IngredientOriginAnalytics.haramOriginByCountry(products, knowledgeBase, topCountries = 10)`

For the `topCountries` countries with the most products containing HARAM ingredients:
one row per country, with one column per origin giving how many products contain a
HARAM ingredient of that origin.

| Column | Description |
|---|---|
| `country` | Country tag |
| `haram_products` | Products with at least one HARAM ingredient |
| one column per origin | Products with a HARAM ingredient of that origin |

## Performance notes

- **Field projection**: only the fields listed above are read from Elasticsearch
  (`es.read.field.include`), not whole documents.
- **Parallel read**: the products index is read in slices of `ES_DOCS_PER_PARTITION`
  documents with large scroll pages.
- **Single read, single count**: products are read once and kept in memory
  (`MEMORY_AND_DISK`). The total is counted once and passed to every analysis.
- **Broadcast joins**: the knowledge base and the top-countries list are small, so they
  are broadcast instead of shuffling the products.
- **Knowledge base cached**: read once, used by both origin analyses.
- **Deduplication inside arrays**: `array_distinct` before `explode` instead of
  `distinct()` over all rows.
