# World Bank Population Data Pipeline | AWS + PySpark + Apache Airflow

## Project Overview

An end-to-end data engineering project that extracts population data from the World Bank API, processes it using AWS services and PySpark, and organizes it into analytical datasets using the Medallion Architecture.

The pipeline uses **Apache Airflow** for orchestration, coordinating AWS Lambda, Amazon S3, AWS Glue and AWS Glue Crawlers.

## Architecture

```text
              World Bank API
                    |
                    v
             Apache Airflow
             (Local Execution)
                    |
                    v
              AWS Lambda
             Data Extraction
                    |
                    v
             Amazon S3 - Bronze
               Raw JSON Data
                    |
                    v
              AWS Glue + PySpark
              Silver Transformation
                    |
                    v
             Amazon S3 - Silver
                Parquet Data
                    |
                    v
              AWS Glue Crawler
                    |
                    v
              AWS Glue + PySpark
               Gold Transformation
                    |
                    v
              Amazon S3 - Gold
          Analytical Parquet Datasets
                    |
                    v
              AWS Glue Crawler
                    |
                    v
              AWS Glue Data Catalog
                    |
                    v
                  Athena
```

## Technologies Used

- **Python** – Application and ingestion logic
- **Apache Airflow** – Workflow orchestration
- **AWS Lambda** – API data ingestion
- **Amazon S3** – Data lake storage
- **AWS Glue** – Serverless ETL processing
- **PySpark** – Data transformation
- **AWS Glue Data Catalog** – Metadata management
- **Amazon Athena** – SQL querying and validation
- **AWS SAM** – Lambda deployment and infrastructure
- **Git & GitHub** – Version control

## Data Source

World Bank Open Data API:

`https://api.worldbank.org/v2/country/all/indicator/SP.POP.TOTL`

- Indicator: Total Population
- Indicator Code: `SP.POP.TOTL`
- Historical coverage: 1960–2025

## Medallion Architecture

### 1. Bronze Layer – Raw Data

- Extracts population data from the World Bank API.
- Uses AWS Lambda to retrieve paginated API responses.
- Stores raw JSON responses in Amazon S3.
- Organizes data using date-based folder partitioning.

S3 location:

`s3://my-world-bank-data/raw/world_bank/population/`

### 2. Silver Layer – Cleaned Data

Uses AWS Glue and PySpark to:

- Flatten nested API responses.
- Standardize column names and data types.
- Handle missing and invalid records.
- Remove duplicate records.
- Validate data quality.
- Separate rejected records for further inspection.
- Convert the processed data into Parquet format.
- Partition output by year.

S3 location:

`s3://my-world-bank-data/curated/world_bank/population/`

Glue job: `world_bank_job`

### 3. Gold Layer – Analytical Data

Creates three analytical datasets:

| Dataset | Description |
|---|---|
| `gold_country_population` | Country-wise historical population |
| `gold_country_growth` | Population changes and growth percentages |
| `gold_latest_population` | Latest available population for each country |

S3 locations:

- `s3://my-world-bank-data/gold/world_bank/country_population/`
- `s3://my-world-bank-data/gold/world_bank/country_growth/`
- `s3://my-world-bank-data/gold/world_bank/latest_population/`

Glue job: `world_bank_gold_job`

## Apache Airflow Orchestration

Apache Airflow is used locally to coordinate the complete pipeline.

The DAG is located at:

`dags/world_bank_population_pipeline.py`

### Workflow Tasks

1. Invoke AWS Lambda to ingest World Bank API data.
2. Execute the Silver AWS Glue job.
3. Run the Silver Glue Crawler.
4. Execute the Gold AWS Glue job.
5. Run the Gold Glue Crawler.

The DAG defines task dependencies so each stage runs after its preceding stage completes.

Additional orchestration capabilities include:

- Configurable AWS connection.
- Task retries and retry delays.
- Synchronous Lambda invocation.
- Waiting for Glue jobs and crawlers to complete.
- Pipeline failure handling through Airflow task states.

The DAG is initially configured for manual execution.

## Project Structure

```text
AWS-world-bank-data-pipeline/
│
├── dags/
│   └── world_bank_population_pipeline.py
│
├── src/
│   ├── handler.py
│   ├── ingestion/
│   └── common/
│
├── glue/
│   ├── population_etl.py
│   └── population_gold_etl.py
│
├── iam/
│   └── airflow_orchestration_policy.json
│
├── requirements.txt
├── template.yaml
├── .env.example
├── .gitignore
└── README.md
```

## Configuration and Execution

### Prerequisites

- Python
- Apache Airflow
- AWS CLI
- AWS account with appropriate IAM permissions
- Access to the existing Lambda function, Glue jobs and crawlers

### AWS Configuration

Configure AWS credentials locally using the AWS CLI.

Create an Airflow connection named `aws_default` with the AWS region:

`ap-southeast-2`

Configure the following environment variables for the DAG:

```text
AWS_REGION=ap-southeast-2
WORLD_BANK_LAMBDA_FUNCTION_NAME=<lambda-function-name>
WORLD_BANK_SILVER_GLUE_JOB=world_bank_job
WORLD_BANK_GOLD_GLUE_JOB=world_bank_gold_job
WORLD_BANK_SILVER_CRAWLER=<silver-crawler-name>
WORLD_BANK_GOLD_CRAWLER=world_bank_gold_crawler
```

Do not commit AWS credentials or `.env` files to GitHub.

### Airflow Dependencies

Install the Amazon provider in the Airflow environment using a version compatible with the installed Airflow release.

The project dependencies are listed in `requirements.txt`.

### Running the Pipeline

1. Start your local Airflow environment.
2. Place the DAG in the Airflow DAGs directory.
3. Configure the AWS connection and required environment variables.
4. Open the Airflow web interface.
5. Enable `world_bank_population_pipeline`.
6. Trigger the DAG manually.
7. Monitor task execution and logs.

## Data Quality and Validation

The pipeline was validated using AWS Glue and Amazon Athena.

| Metric | Result |
|---|---:|
| Raw records ingested | 17,556 |
| Valid Silver records | 17,490 |
| Rejected records | 66 |
| Entities | 265 |
| Historical years | 66 |
| Year coverage | 1960–2025 |
| Gold population records | 17,490 |
| Gold growth records | 17,490 |
| Latest population records | 265 |

Additional validation included duplicate checks, null-value analysis and population data verification.

## Future Enhancements

- Add automated scheduling and monitoring through Airflow.
- Implement incremental data processing.
- Introduce additional data quality checks.
- Improve pipeline alerting and failure notifications.
- Integrate Snowflake for downstream analytics.
- Add automated testing and CI/CD.

## Author

**Ayush Meena**

Data Engineering | AWS | Python | SQL | PySpark | Apache Airflow

GitHub: https://github.com/DarGitup/AWS-world-bank-data-pipeline
