
"""
World Bank Population Pipeline
Orchestrates AWS Lambda, AWS Glue jobs, and Glue Crawlers.
"""

import json
import os
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.providers.amazon.aws.operators.lambda_function import (
    LambdaInvokeFunctionOperator,
)
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import (
    GlueCrawlerRunOperator,
)


# ---------------------------------------------------------------------
# AWS CONFIGURATION
# Set these as environment variables in your local Airflow environment.
# ---------------------------------------------------------------------

AWS_CONN_ID = "aws_default"
AWS_REGION = os.getenv("AWS_REGION", "ap-southeast-2")

LAMBDA_FUNCTION_NAME = os.getenv(
    "WORLD_BANK_LAMBDA_FUNCTION_NAME",
    "world-bank-population-pip-WorldBankIngestionFuncti-llmOtNgQsKxw",
)

SILVER_GLUE_JOB = os.getenv(
    "WORLD_BANK_SILVER_GLUE_JOB",
    "world_bank_job",
)

GOLD_GLUE_JOB = os.getenv(
    "WORLD_BANK_GOLD_GLUE_JOB",
    "world_bank_gold_job",
)

SILVER_CRAWLER = os.getenv(
    "WORLD_BANK_SILVER_CRAWLER",
    "world_bank_silver_crawler",
)

GOLD_CRAWLER = os.getenv(
    "WORLD_BANK_GOLD_CRAWLER",
    "world_bank_gold_crawler",
)


# ---------------------------------------------------------------------
# DEFAULT TASK BEHAVIOUR
# ---------------------------------------------------------------------

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


# ---------------------------------------------------------------------
# DAG DEFINITION
# ---------------------------------------------------------------------

with DAG(
    dag_id="world_bank_population_pipeline",
    description="Orchestrates World Bank population ingestion and AWS Glue ETL",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,  # Manual execution initially
    catchup=False,
    max_active_runs=1,
    tags=["world-bank", "aws", "data-engineering", "pyspark"],
) as dag:

    # Task 1: Invoke Lambda to extract World Bank API data
    ingest_world_bank_data = LambdaInvokeFunctionOperator(
        task_id="ingest_world_bank_data",
        function_name=LAMBDA_FUNCTION_NAME,
        aws_conn_id=AWS_CONN_ID,
        region_name=AWS_REGION,
        invocation_type="RequestResponse",
        log_type="Tail",
        payload=json.dumps({}),
    )

    # Task 2: Execute Silver transformation Glue job
    run_silver_glue_job = GlueJobOperator(
        task_id="run_silver_glue_job",
        job_name=SILVER_GLUE_JOB,
        aws_conn_id=AWS_CONN_ID,
        region_name=AWS_REGION,
        wait_for_completion=True,
        verbose=True,
        job_poll_interval=30,
        waiter_delay=60,
        waiter_max_attempts=120,
    )

    # Task 3: Update Glue Data Catalog with Silver dataset
    run_silver_crawler = GlueCrawlerRunOperator(
        task_id="run_silver_crawler",
        crawler_name=SILVER_CRAWLER,
        aws_conn_id=AWS_CONN_ID,
        poll_interval=15,
        wait_for_completion=True,
        fail_on_already_running=False,
    )

    # Task 4: Execute Gold transformation Glue job
    run_gold_glue_job = GlueJobOperator(
        task_id="run_gold_glue_job",
        job_name=GOLD_GLUE_JOB,
        aws_conn_id=AWS_CONN_ID,
        region_name=AWS_REGION,
        wait_for_completion=True,
        verbose=True,
        job_poll_interval=30,
        waiter_delay=60,
        waiter_max_attempts=120,
    )

    # Task 5: Update Glue Data Catalog with Gold datasets
    run_gold_crawler = GlueCrawlerRunOperator(
        task_id="run_gold_crawler",
        crawler_name=GOLD_CRAWLER,
        aws_conn_id=AWS_CONN_ID,
        poll_interval=15,
        wait_for_completion=True,
        fail_on_already_running=False,
    )

    # -----------------------------------------------------------------
    # TASK DEPENDENCIES
    # -----------------------------------------------------------------

    (
        ingest_world_bank_data >> run_silver_glue_job >> run_silver_crawler >> run_gold_glue_job >> run_gold_crawler
    )
