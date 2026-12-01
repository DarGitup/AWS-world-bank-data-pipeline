
import logging
import os
import sys

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col,
    explode,
    trim,
    concat_ws,
    when
)


# --------------------------------------------------
# 1. CONFIGURATION
# --------------------------------------------------

RAW_S3_PATH = (
    "s3://my-world-bank-data/raw/world_bank/population/"
)

CURATED_S3_PATH = (
    "s3://my-world-bank-data/curated/world_bank/population/"
)

QUARANTINE_S3_PATH = (
    "s3://my-world-bank-data/quarantine/world_bank/population/"
)

OUTPUT_FORMAT = "parquet"


# Local testing paths

LOCAL_INPUT_PATH = os.getenv(
    "LOCAL_INPUT_PATH",
    "data/raw/population.json"
)

LOCAL_OUTPUT_PATH = os.getenv(
    "LOCAL_OUTPUT_PATH",
    "data/curated/population"
)

LOCAL_QUARANTINE_PATH = os.getenv(
    "LOCAL_QUARANTINE_PATH",
    "data/quarantine/population"
)


# --------------------------------------------------
# 2. LOGGING
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    stream=sys.stdout,
    force=True
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# 3. SPARK INITIALIZATION
# --------------------------------------------------

def create_spark_session():

    if "--JOB_NAME" in sys.argv:

        from awsglue.context import GlueContext

        glue_context = GlueContext(
            SparkSession.builder.getOrCreate().sparkContext
        )

        spark = glue_context.spark_session

        logger.info("AWS Glue Spark session initialized")

        return spark, glue_context

    spark = (
        SparkSession.builder
        .appName("WorldBankPopulationETL")
        .master("local[*]")
        .getOrCreate()
    )

    logger.info("Local Spark session initialized")

    return spark, None


# --------------------------------------------------
# 4. READ RAW JSON DATA
# --------------------------------------------------

def read_raw_data(
    spark: SparkSession,
    input_path: str
) -> DataFrame:

    logger.info("Reading raw World Bank JSON data")

    df = (
        spark.read
        .option("multiLine", "true")
        .option("recursiveFileLookup", "true")
        .json(input_path)
    )

    logger.info("Raw JSON data loaded successfully")

    return df


# --------------------------------------------------
# 5. FLATTEN NESTED RECORDS
# --------------------------------------------------

def flatten_records(df: DataFrame) -> DataFrame:

    logger.info("Flattening nested World Bank records")

    flattened_df = (
        df
        .select(
            explode(col("records")).alias("record")
        )
        .select(
            col("record.indicator.id").alias("indicator_id"),
            col("record.indicator.value").alias("indicator_name"),
            col("record.country.id").alias("country_id"),
            col("record.country.value").alias("country_name"),
            col("record.countryiso3code").alias("country_iso3"),
            col("record.date").alias("year"),

            # Preserve original value for data quality checks
            col("record.value").alias("population_raw"),

            col("record.unit").alias("unit"),
            col("record.obs_status").alias("observation_status")
        )
    )

    logger.info("Nested records flattened successfully")

    return flattened_df


# --------------------------------------------------
# 6. DATA TYPE CONVERSION AND CLEANING
# --------------------------------------------------

def transform_data(df: DataFrame) -> DataFrame:

    logger.info("Starting data transformations")

    transformed_df = (
        df
        .withColumn(
            "indicator_id",
            trim(col("indicator_id"))
        )
        .withColumn(
            "indicator_name",
            trim(col("indicator_name"))
        )
        .withColumn(
            "country_id",
            trim(col("country_id"))
        )
        .withColumn(
            "country_name",
            trim(col("country_name"))
        )
        .withColumn(
            "country_iso3",
            trim(col("country_iso3"))
        )
        .withColumn(
            "year",
            trim(col("year")).cast("integer")
        )
        .withColumn(
            "population",
            col("population_raw").cast("long")
        )
        .withColumn(
            "unit",
            trim(col("unit"))
        )
        .withColumn(
            "observation_status",
            trim(col("observation_status"))
        )
    )

    logger.info("Data transformations completed")

    return transformed_df


# --------------------------------------------------
# 7. DATA QUALITY VALIDATION
# --------------------------------------------------

def validate_data(df: DataFrame):

    logger.info("Starting data quality validation")

    validated_df = df.withColumn(
        "rejection_reason",
        concat_ws(
            "; ",

            when(
                col("indicator_id").isNull()
                | (col("indicator_id") == ""),
                "Missing indicator ID"
            ),

            when(
                col("country_id").isNull()
                | (col("country_id") == ""),
                "Missing country ID"
            ),

            when(
                col("country_name").isNull()
                | (col("country_name") == ""),
                "Missing country name"
            ),

            when(
                col("year").isNull()
                | (~col("year").between(1900, 2100)),
                "Invalid year"
            ),

            when(
                col("population_raw").isNotNull()
                & col("population").isNull(),
                "Invalid population: non-numeric value"
            ),

            when(
                col("population") < 0,
                "Invalid population: negative value"
            ),

            when(
                (col("country_id") == "XY")
                | (col("country_name") == "Not classified"),
                "Non-country record: Not classified"
            )
        )
    )

    valid_df = (
        validated_df
        .filter(col("rejection_reason") == "")
        .drop(
            "rejection_reason",
            "population_raw"
        )
    )

    rejected_df = (
        validated_df
        .filter(col("rejection_reason") != "")
    )

    logger.info("Data quality validation completed")

    return valid_df, rejected_df


# --------------------------------------------------
# 8. REMOVE DUPLICATES
# --------------------------------------------------

def remove_duplicates(df: DataFrame) -> DataFrame:

    logger.info("Removing duplicate records")

    deduplicated_df = df.dropDuplicates(
        [
            "indicator_id",
            "country_id",
            "year"
        ]
    )

    logger.info("Duplicate removal completed")

    return deduplicated_df


# --------------------------------------------------
# 9. WRITE QUARANTINED RECORDS
# --------------------------------------------------

def write_quarantine_data(
    df: DataFrame,
    output_path: str
):

    rejected_count = df.count()

    if rejected_count == 0:

        logger.info("No rejected records found")

        return

    logger.warning(
        "Writing %s rejected records to quarantine",
        rejected_count
    )

    (
        df.write
        .format(OUTPUT_FORMAT)
        .mode("overwrite")
        .parquet(output_path)
    )

    logger.info("Quarantine data written successfully")


# --------------------------------------------------
# 10. WRITE CURATED PARQUET DATA
# --------------------------------------------------

def write_curated_data(
    df: DataFrame,
    output_path: str
):

    logger.info("Writing curated data in Parquet format")

    (
        df.write
        .format(OUTPUT_FORMAT)
        .mode("overwrite")
        .partitionBy("year")
        .parquet(output_path)
    )

    logger.info("Curated Parquet data written successfully")


# --------------------------------------------------
# 11. MAIN ETL PIPELINE
# --------------------------------------------------

def run_pipeline(
    spark: SparkSession,
    input_path: str,
    output_path: str,
    quarantine_path: str
):

    logger.info("World Bank ETL pipeline started")

    # Read raw data

    raw_df = read_raw_data(
        spark,
        input_path
    )

    raw_count = raw_df.count()

    logger.info(
        "Raw JSON documents read: %s",
        raw_count
    )

    if raw_count == 0:
        raise ValueError(
            "No raw JSON documents found"
        )

    # Flatten nested records

    flattened_df = flatten_records(raw_df)

    flattened_count = flattened_df.count()

    logger.info(
        "Flattened records: %s",
        flattened_count
    )

    if flattened_count == 0:
        raise ValueError(
            "No records found in the raw JSON data"
        )

    # Transform data

    transformed_df = transform_data(flattened_df)

    # Validate data

    valid_df, rejected_df = validate_data(
        transformed_df
    )

    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    logger.info(
        "Valid records: %s",
        valid_count
    )

    logger.info(
        "Rejected records: %s",
        rejected_count
    )

    # Write rejected records separately

    write_quarantine_data(
        rejected_df,
        quarantine_path
    )

    if valid_count == 0:
        raise ValueError(
            "No valid records available for curated output"
        )

    # Remove duplicates

    deduplicated_df = remove_duplicates(
        valid_df
    )

    final_count = deduplicated_df.count()

    logger.info(
        "Records after deduplication: %s",
        final_count
    )

    logger.info(
        "Duplicate records removed: %s",
        valid_count - final_count
    )

    # Write final curated data

    write_curated_data(
        deduplicated_df,
        output_path
    )

    logger.info(
        "World Bank ETL pipeline completed successfully"
    )

    return {
        "raw_documents": raw_count,
        "flattened_records": flattened_count,
        "valid_records": valid_count,
        "rejected_records": rejected_count,
        "final_records": final_count
    }


# --------------------------------------------------
# 12. APPLICATION ENTRY POINT
# --------------------------------------------------

def main():

    is_glue = "--JOB_NAME" in sys.argv

    spark = None
    glue_context = None
    glue_job = None

    try:

        spark, glue_context = create_spark_session()

        if is_glue:

            from awsglue.utils import getResolvedOptions
            from awsglue.job import Job

            args = getResolvedOptions(
                sys.argv,
                ["JOB_NAME"]
            )

            glue_job = Job(glue_context)

            glue_job.init(
                args["JOB_NAME"],
                args
            )

            input_path = RAW_S3_PATH
            output_path = CURATED_S3_PATH
            quarantine_path = QUARANTINE_S3_PATH

        else:

            input_path = LOCAL_INPUT_PATH
            output_path = LOCAL_OUTPUT_PATH
            quarantine_path = LOCAL_QUARANTINE_PATH

        results = run_pipeline(
            spark,
            input_path,
            output_path,
            quarantine_path
        )

        logger.info(
            "ETL execution summary: %s",
            results
        )

        if glue_job is not None:
            glue_job.commit()

    except Exception:

        logger.exception(
            "World Bank ETL pipeline failed"
        )

        raise

    finally:

        if spark is not None and not is_glue:
            spark.stop()


if __name__ == "__main__":
    main()
