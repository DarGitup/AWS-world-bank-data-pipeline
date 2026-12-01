
import sys
import logging

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions


# --------------------------------------------------
# 1. Logging configuration
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# 2. Initialize Glue and Spark
# --------------------------------------------------

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

logger.info("World Bank Gold ETL job started")


# --------------------------------------------------
# 3. S3 paths
# --------------------------------------------------

SOURCE_PATH = (
    "s3://my-world-bank-data/"
    "curated/world_bank/population/"
)

GOLD_BASE_PATH = (
    "s3://my-world-bank-data/"
    "gold/world_bank/"
)

COUNTRY_POPULATION_PATH = (
    GOLD_BASE_PATH + "country_population/"
)

COUNTRY_GROWTH_PATH = (
    GOLD_BASE_PATH + "country_growth/"
)

LATEST_POPULATION_PATH = (
    GOLD_BASE_PATH + "latest_population/"
)


# --------------------------------------------------
# 4. Read Silver layer
# --------------------------------------------------

logger.info("Reading Silver layer Parquet data")

df = spark.read.parquet(SOURCE_PATH)

df = df.select(
    "indicator_id",
    "indicator_name",
    "country_id",
    "country_name",
    "country_iso3",
    "unit",
    "observation_status",
    "population",
    "year"
)

df = (
    df
    .withColumn("population", F.col("population").cast("long"))
    .withColumn("year", F.col("year").cast("integer"))
)

source_count = df.count()

logger.info("Silver records loaded: %s", source_count)

if source_count == 0:
    raise ValueError("Silver layer contains no records")


# --------------------------------------------------
# 5. Basic data quality checks
# --------------------------------------------------

logger.info("Running Gold input validation")

required_columns = [
    "indicator_id",
    "country_id",
    "country_name",
    "year"
]

for column in required_columns:
    null_count = df.filter(
        F.col(column).isNull()
    ).count()

    if null_count > 0:
        raise ValueError(
            f"Required column {column} contains "
            f"{null_count} null records"
        )

df = df.dropDuplicates(
    ["indicator_id", "country_id", "year"]
)

logger.info(
    "Records after duplicate removal: %s",
    df.count()
)


# --------------------------------------------------
# 6. GOLD DATASET 1:
#    Country-wise population by year
# --------------------------------------------------

logger.info("Building Gold country population dataset")

country_population_df = df.select(
    "indicator_id",
    "indicator_name",
    "country_id",
    "country_name",
    "country_iso3",
    "population",
    "year"
)

(
    country_population_df
    .write
    .mode("overwrite")
    .partitionBy("year")
    .parquet(COUNTRY_POPULATION_PATH)
)

logger.info(
    "Country population dataset written successfully"
)


# --------------------------------------------------
# 7. GOLD DATASET 2:
#    Annual population growth
# --------------------------------------------------

logger.info("Building Gold country growth dataset")

population_window = (
    Window
    .partitionBy("country_id", "indicator_id")
    .orderBy("year")
)

country_growth_df = (
    df
    .withColumn(
        "previous_year",
        F.lag("year").over(population_window)
    )
    .withColumn(
        "previous_population",
        F.lag("population").over(population_window)
    )
    .withColumn(
        "population_change",
        F.when(
            F.col("population").isNotNull()
            & F.col("previous_population").isNotNull()
            & (F.col("previous_population") != 0),
            F.col("population") - F.col("previous_population")
        ).otherwise(None)
    )
    .withColumn(
        "population_growth_percentage",
        F.when(
            F.col("population").isNotNull()
            & F.col("previous_population").isNotNull()
            & (F.col("previous_population") != 0),
            (
                (
                    F.col("population")
                    - F.col("previous_population")
                )
                / F.col("previous_population")
            ) * 100
        ).otherwise(None)
    )
    .select(
        "indicator_id",
        "country_id",
        "country_name",
        "country_iso3",
        "year",
        "previous_year",
        "population",
        "previous_population",
        "population_change",
        "population_growth_percentage"
    )
)

(
    country_growth_df
    .write
    .mode("overwrite")
    .partitionBy("year")
    .parquet(COUNTRY_GROWTH_PATH)
)

logger.info(
    "Country growth dataset written successfully"
)


# --------------------------------------------------
# 8. GOLD DATASET 3:
#    Latest available population by country
# --------------------------------------------------

logger.info("Building Gold latest population dataset")

latest_population_window = (
    Window
    .partitionBy("country_id", "indicator_id")
    .orderBy(F.col("year").desc())
)

latest_population_df = (
    df
    .filter(F.col("population").isNotNull())
    .withColumn(
        "row_number",
        F.row_number().over(latest_population_window)
    )
    .filter(F.col("row_number") == 1)
    .drop("row_number")
    .select(
        "indicator_id",
        "indicator_name",
        "country_id",
        "country_name",
        "country_iso3",
        "population",
        "year"
    )
)

(
    latest_population_df
    .write
    .mode("overwrite")
    .parquet(LATEST_POPULATION_PATH)
)

logger.info(
    "Latest population dataset written successfully"
)


# --------------------------------------------------
# 9. Final metrics
# --------------------------------------------------

population_count = country_population_df.count()
growth_count = country_growth_df.count()
latest_count = latest_population_df.count()

logger.info("---------------------------------------")
logger.info("GOLD ETL EXECUTION SUMMARY")
logger.info("---------------------------------------")
logger.info("Silver input records: %s", source_count)
logger.info("Gold population records: %s", population_count)
logger.info("Gold growth records: %s", growth_count)
logger.info("Gold latest population records: %s", latest_count)
logger.info("Gold output location: %s", GOLD_BASE_PATH)
logger.info("---------------------------------------")

logger.info("World Bank Gold ETL job completed successfully")

job.commit()
