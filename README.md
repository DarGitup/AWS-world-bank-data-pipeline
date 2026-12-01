# World Bank Population Data Engineering Pipeline

An end-to-end AWS data engineering project that extracts historical population data from the World Bank API, processes it through a Bronze–Silver–Gold architecture, and produces analytics-ready datasets using AWS services.

## Project Overview

This project demonstrates an AWS-based batch data pipeline that ingests population data from the World Bank API, stores raw records in Amazon S3, transforms and validates the data using AWS Glue and PySpark, and creates business-ready datasets for analytical querying through Amazon Athena.

The pipeline follows the **Medallion Architecture**:

- **Bronze:** Raw source data.
- **Silver:** Cleaned, validated and structured data.
- **Gold:** Business-ready analytical datasets.

## Architecture

```text
                World Bank API
                       |
                       v
                 AWS Lambda
              (Python 3.12)
                       |
                       v
                  Amazon S3
                 BRONZE LAYER
                  Raw JSON
                       |
                       v
                   AWS Glue
                  PySpark ETL
                       |
             Data Cleaning & Validation
             Flattening & Deduplication
                       |
                       v
                  Amazon S3
                 SILVER LAYER
                Curated Parquet
                       |
                       v
                   AWS Glue
                Gold Transformation
                       |
          +------------+-------------+
          |            |              |
          v            v              v
      Country       Country         Latest
     Population     Growth         Population
          |            |              |
          +------------+-------------+
                       |
                       v
                  Amazon S3
                  GOLD LAYER
                Business Parquet
                       |
                       v
                 AWS Glue Crawler
                       |
                       v
              AWS Glue Data Catalog
                       |
                       v
                 Amazon Athena
              Analytical SQL Queries
```

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.12 | API ingestion and application logic |
| World Bank API | Population data source |
| AWS Lambda | Serverless data ingestion |
| Amazon S3 | Data lake storage |
| AWS Glue | ETL processing and orchestration of transformations |
| PySpark | Data transformation and analytical calculations |
| AWS Glue Data Catalog | Dataset metadata management |
| AWS Glue Crawler | Schema discovery and table registration |
| Amazon Athena | SQL-based data validation and analytics |
| AWS SAM | Lambda infrastructure deployment |
| Git & GitHub | Version control and source code management |

## Data Source

**World Bank Population Indicator**

- Indicator: `SP.POP.TOTL`
- Description: Population, total
- API endpoint:

```text
https://api.worldbank.org/v2/country/all/indicator/SP.POP.TOTL
```

The ingestion process retrieves paginated API responses and stores the raw data in Amazon S3.

## Medallion Architecture

### 1. Bronze Layer – Raw Data

**Storage:** Amazon S3

**Format:** JSON

The Bronze layer stores the original World Bank API response without applying business transformations.

Responsibilities:

- Retrieve paginated API responses.
- Handle API request timeouts.
- Extract population records.
- Preserve source data in its raw form.
- Organize objects using date-based S3 prefixes.

S3 location:

```text
s3://my-world-bank-data/raw/world_bank/population/
```

Example structure:

```text
raw/
└── world_bank/
    └── population/
        └── YYYY/
            └── MM/
                └── DD/
                    └── population_*.json
```

**Ingestion results:**

- 18 API pages retrieved.
- 17,556 raw records ingested.

### 2. Silver Layer – Curated Data

**Processing:** AWS Glue with PySpark

**Storage:** Amazon S3

**Format:** Parquet

The Silver layer transforms raw JSON records into structured, validated datasets.

Transformations include:

- Flattening nested API response structures.
- Selecting relevant population attributes.
- Standardizing data types.
- Trimming and cleaning values.
- Validating required fields.
- Removing duplicate records.
- Separating rejected records into quarantine storage.
- Partitioning curated data by year.

The transformation preserves legitimate missing population values rather than replacing them with zero.

**Curated dataset columns:**

| Column | Description |
|---|---|
| indicator_id | World Bank indicator identifier |
| indicator_name | Indicator description |
| country_id | Country or entity identifier |
| country_name | Country or entity name |
| country_iso3 | ISO3 country code |
| unit | Measurement unit |
| observation_status | Source observation status |
| population | Population value |
| year | Observation year |

S3 location:

```text
s3://my-world-bank-data/curated/world_bank/population/
```

**Silver processing results:**

| Metric | Result |
|---|---:|
| Flattened records | 17,556 |
| Valid records | 17,490 |
| Rejected records | 66 |
| Distinct entities | 265 |
| Distinct years | 66 |
| Historical range | 1960–2025 |

Rejected records are stored separately for inspection.

### 3. Gold Layer – Business-Ready Data

**Processing:** AWS Glue with PySpark

**Storage:** Amazon S3

**Format:** Parquet

The Gold layer transforms curated Silver data into analytical datasets designed for business reporting and consumption.

Three datasets are generated.

#### A. Country Population

**Dataset:** `gold_country_population`

Contains country-wise population observations across historical years.

Includes:

- Country information.
- Population values.
- World Bank indicator information.
- Observation year.

S3 location:

```text
s3://my-world-bank-data/gold/world_bank/country_population/
```

Record count: **17,490**

#### B. Country Population Growth

**Dataset:** `gold_country_growth`

Calculates population changes using the previous available observation for each country and indicator.

Business metrics:

- Previous year.
- Previous population.
- Current population.
- Absolute population change.
- Population growth percentage.

Formula:

```text
Population Change =
Current Population - Previous Population
```

```text
Growth Percentage =
((Current Population - Previous Population)
 / Previous Population) * 100
```

Growth is left null when the current or previous population is missing, or when the previous population is zero.

S3 location:

```text
s3://my-world-bank-data/gold/world_bank/country_growth/
```

Record count: **17,490**

#### C. Latest Country Population

**Dataset:** `gold_latest_population`

Identifies the latest available non-null population observation for each country and indicator.

Includes:

- Country information.
- Latest population value.
- Latest available observation year.

S3 location:

```text
s3://my-world-bank-data/gold/world_bank/latest_population/
```

Record count: **265**

## Amazon Athena Validation

Amazon Athena is used to validate the Silver and Gold datasets through SQL queries.

The Glue Data Catalog contains the following tables:

| Table | Layer |
|---|---|
| `curatedpopulation` | Silver |
| `gold_country_population` | Gold |
| `gold_country_growth` | Gold |
| `gold_latest_population` | Gold |

### Gold Record Count Validation

```sql
SELECT
    'gold_country_population' AS dataset,
    COUNT(*) AS total_records
FROM world_bank_db.gold_country_population

UNION ALL

SELECT
    'gold_country_growth',
    COUNT(*)
FROM world_bank_db.gold_country_growth

UNION ALL

SELECT
    'gold_latest_population',
    COUNT(*)
FROM world_bank_db.gold_latest_population;
```

**Validated results:**

| Dataset | Records |
|---|---:|
| gold_country_population | 17,490 |
| gold_country_growth | 17,490 |
| gold_latest_population | 265 |

### Additional Data Quality Checks

The Silver dataset was also validated for:

- Duplicate country-indicator-year combinations.
- Null country identifiers.
- Null observation years.
- Legitimate missing population observations.
- Historical year coverage.
- Country-level population values.

Example validation:

```sql
SELECT
    country_name,
    year,
    population
FROM world_bank_db.gold_country_population
WHERE country_name = 'India'
ORDER BY year DESC;
```

## S3 Data Lake Structure

```text
my-world-bank-data/
│
├── raw/
│   └── world_bank/
│       └── population/
│
├── curated/
│   └── world_bank/
│       └── population/
│
├── gold/
│   └── world_bank/
│       ├── country_population/
│       ├── country_growth/
│       └── latest_population/
│
├── quarantine/
│
└── scripts/
    ├── population_etl.py
    └── population_gold_etl.py
```

## Glue Jobs

Two independent AWS Glue jobs are used for data transformation.

| Glue Job | Responsibility |
|---|---|
| `world_bank_job` | Bronze-to-Silver transformation |
| `world_bank_gold_job` | Silver-to-Gold transformation |

The Gold job reads the curated Parquet data from S3 and writes three business datasets to the Gold S3 prefix.

An AWS Glue Crawler discovers the Gold dataset schemas and registers the tables in the Glue Data Catalog.

## Repository Structure

```text
AWS-world-bank-data-pipeline/
│
├── src/
│   └── handler.py
│
├── glue/
│   ├── population_etl.py
│   └── population_gold_etl.py
│
├── tests/
│
├── template.yaml
├── README.md
└── .gitignore
```

The local raw API response and generated Python cache files are excluded from version control.

## Execution Workflow

1. Deploy the ingestion Lambda using AWS SAM.
2. Invoke the Lambda to retrieve World Bank population records.
3. Store the raw JSON response in the Bronze S3 prefix.
4. Run `world_bank_job` to transform and validate the raw records.
5. Store the curated Parquet data in the Silver S3 prefix.
6. Run `world_bank_gold_job` to generate the three Gold datasets.
7. Run the Gold Glue Crawler to register the datasets.
8. Query and validate the tables using Amazon Athena.

## Project Outcomes

This project demonstrates practical implementation of:

- Serverless API ingestion using AWS Lambda.
- AWS S3-based data lake architecture.
- Bronze, Silver and Gold data organization.
- ETL development using Python and PySpark.
- Data validation and deduplication.
- Handling rejected and missing data.
- Parquet storage and year-based partitioning.
- Business-level analytical transformations.
- AWS Glue Data Catalog and Crawlers.
- SQL-based data validation using Amazon Athena.
- Infrastructure deployment using AWS SAM.

## Future Enhancements

Potential future improvements include:

- Incremental ingestion and processing.
- Historical data change detection.
- Optimized partitioning and file sizes.
- Automated ETL orchestration and scheduling.
- Expanded analytical datasets.
- BI dashboard integration.
- Snowflake integration for downstream analytics.

---

**Project Status:** Bronze, Silver and Gold layers implemented and validated on AWS using Amazon S3, AWS Glue and Amazon Athena.
