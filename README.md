# Real-Time Weather Analytics Pipeline — AWS Edition

A production-style serverless ELT pipeline built entirely on AWS free-tier services. An hourly Lambda function pulls current weather data from the OpenWeather API for ~400 cities across every continent and lands it as newline-delimited JSON in S3. Athena (powered by the AWS Glue Data Catalog) queries the raw lake directly. dbt-Athena transforms that data into clean Parquet staging, intermediate, and mart tables. Metabase connects to Athena over JDBC and serves interactive dashboards — no dedicated database server at any point in the stack.

---

## Architecture

```mermaid
flowchart TD
    OW["OpenWeather API"]
    EB["EventBridge\nrate(1 hour)"]
    LF["AWS Lambda\nweather-extract\nPython 3.12"]
    S3R["S3 — Raw Layer\nraw/weather/year=YYYY/month=MM/day=DD/\nnewline-delimited JSON"]
    GC["Glue Data Catalog\nweather_db\nexternal table + partition projection"]
    ATH["Amazon Athena\nServerless SQL engine"]
    DBT["dbt-athena\nStaging → Intermediate → Marts"]
    S3T["S3 — Transformed Layer\ndbt-data/ Parquet"]
    MB["Metabase\nDocker localhost:3000\nAthena JDBC"]

    EB -->|"triggers hourly"| LF
    LF -->|"HTTPS"| OW
    OW -->|"JSON"| LF
    LF -->|"PutObject NDJSON"| S3R
    S3R -->|"partition projection"| GC
    GC --> ATH
    ATH --> DBT
    DBT -->|"Parquet CTAS"| S3T
    DBT -->|"registers tables"| GC
    S3T --> ATH
    ATH -->|"JDBC"| MB
```

**No traditional database.** Storage is S3 (files), schema is Glue (metadata), compute is Athena (SQL engine). This is the standard AWS data lake pattern used in production at most AWS-native data companies.

---

## Stack

| Layer | Technology | Role |
|-------|-----------|------|
| Source | [OpenWeather API](https://openweathermap.org/api) | Current weather for ~400 cities |
| Scheduler | AWS EventBridge | `rate(1 hour)` — triggers Lambda |
| Extraction | AWS Lambda (Python 3.12) | Fetches weather, writes NDJSON to S3 |
| Storage | Amazon S3 | Raw JSON + dbt Parquet output |
| Metadata | AWS Glue Data Catalog | Schema registry for all tables |
| Query engine | Amazon Athena | Serverless SQL over S3 |
| Transformation | dbt + dbt-athena-community | Staging / intermediate / mart models |
| Dashboards | Metabase (Docker) | BI layer on top of Athena |
| CI/CD | GitHub Actions | Lambda deploy + daily dbt run + dbt CI |

---

## Project layout

```
weather-pipeline/
├── lambda/                       # Extraction function deployed to AWS Lambda
│   ├── handler.py                # All Lambda logic
│   ├── cities.json               # ~400 cities with lat/lon coordinates
│   ├── requirements.txt
│   ├── build.sh                  # Builds lambda/dist/weather_extract.zip
│   └── deploy.sh                 # Builds + uploads to AWS Lambda
├── infra/                        # One-time AWS setup artefacts
│   ├── athena_ddl.sql            # Glue DB + weather_raw external table DDL
│   ├── athena_query.sh           # CLI helper: run a single Athena query
│   ├── eventbridge_schedule.json # EventBridge rule + target reference
│   ├── lambda_iam_policy.json    # Minimum IAM policy for Lambda role (template)
│   ├── lambda_trust_policy.json  # Trust policy for Lambda execution role
│   ├── dbt_iam_policy.json       # Minimum IAM policy for dbt principal (template)
│   └── render.sh                 # Substitutes real values into *.local.* files
├── dbt_weather/                  # dbt project (Athena adapter)
│   ├── dbt_project.yml           # Project config — Parquet, schema layout
│   ├── profiles.yml              # Athena connection (reads from env vars)
│   ├── packages.yml              # dbt_utils
│   ├── macros/                   # celsius_to_fahrenheit macro
│   ├── models/
│   │   ├── staging/              # stg_weather_raw
│   │   ├── intermediate/         # int_daily_averages, int_city_comparison
│   │   └── marts/                # mart_weather_daily, mart_city_rankings
│   └── tests/                    # assert_temperature_range singular test
├── .github/workflows/
│   ├── dbt_ci.yml                # dbt compile + test on every PR
│   ├── dbt_daily.yml             # dbt run + test at 06:00 UTC daily
│   └── lambda_deploy.yml         # Rebuilds + ships Lambda zip on push to main
├── docker-compose.yml            # Metabase only
├── docs/
│   ├── architecture.md           # End-to-end flow and component breakdown
│   ├── aws-platform.md           # S3, Glue, Athena, EventBridge, IAM deep dive
│   ├── lambda.md                 # Lambda extraction function detail
│   ├── dbt.md                    # dbt project, models, tests, and runs
│   ├── metabase.md               # Metabase setup, connection, and dashboards
│   ├── ci-cd.md                  # GitHub Actions workflows and secrets
│   └── SETUP.md                  # Step-by-step build walkthrough with every command
├── requirements.txt              # Local dev: dbt-athena, boto3
└── .env.example                  # Environment variable template
```

---

## Documentation

Each technology has a dedicated guide:

| Guide | What it covers |
|-------|---------------|
| [Architecture](docs/architecture.md) | End-to-end data flow, component responsibilities, scheduling, technology choices |
| [AWS Platform](docs/aws-platform.md) | S3 layout, Glue Data Catalog, partition projection, Athena, EventBridge, IAM policies |
| [Lambda](docs/lambda.md) | Extraction function, city list, environment variables, deployment, operations, error handling |
| [dbt](docs/dbt.md) | Model layers, Athena connection, all models explained, tests, macros, local runs |
| [Metabase](docs/metabase.md) | Docker setup, Athena connection settings, suggested dashboards, troubleshooting |
| [CI/CD](docs/ci-cd.md) | GitHub Actions workflows, required secrets and variables, IAM for automation |
| [Setup walkthrough](docs/SETUP.md) | Complete command-by-command guide to building the pipeline from zero |

---

## Prerequisites

- An AWS account (free tier is sufficient). Set up a billing alarm.
- AWS CLI v2 configured (`aws configure`).
- Python 3.12 or 3.13, plus Docker Desktop.
- A free OpenWeather API key — https://openweathermap.org/api (no credit card required).

---

## Quick start

> For a complete step-by-step walkthrough including every CLI command and the gotchas encountered during the original build, see [docs/SETUP.md](docs/SETUP.md).

```bash
# 1. Clone and set up local environment
cp .env.example .env    # fill in your real values
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt

# 2. Create AWS resources (S3, Glue, Lambda, EventBridge)
#    Follow docs/SETUP.md sections 2–6

# 3. Run dbt locally to build mart tables
set -a && source .env && set +a
cd dbt_weather
dbt deps && dbt run && dbt test

# 4. Launch Metabase
cd ..
docker compose up -d metabase
# -> open http://localhost:3000 and connect to Athena
```

---

## Data model

| Layer | Table | Materialization | Description |
|-------|-------|----------------|-------------|
| Source | `weather_db.weather_raw` | External JSON | Raw Lambda output, partitioned by year/month/day |
| Staging | `weather_db.stg_weather_raw` | Parquet | Typed columns, `observation_date` and `observation_hour` derived |
| Intermediate | `weather_db.int_daily_averages` | Parquet | Daily avg/min/max per city |
| Intermediate | `weather_db.int_city_comparison` | Parquet | Each day vs city long-run averages |
| Mart | `weather_db.mart_weather_daily` | Parquet | Dashboard-ready: all daily metrics + Fahrenheit |
| Mart | `weather_db.mart_city_rankings` | Parquet | Daily `RANK()` by temperature, humidity, and wind speed |

---

## CI/CD

| Workflow | Trigger | Action |
|----------|---------|--------|
| `dbt_ci.yml` | Push / PR to `main` | `dbt compile` + `dbt test` against isolated CI schema |
| `dbt_daily.yml` | Cron `0 6 * * *` + manual | `dbt run` + `dbt test` against production schema |
| `lambda_deploy.yml` | Push to `main` touching `lambda/**` | Rebuild zip → `aws lambda update-function-code` |

Required GitHub **Secrets:** `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`

Required GitHub **Variables:** `AWS_REGION`, `DBT_S3_STAGING_DIR`, `DBT_S3_DATA_DIR`, `ATHENA_WORKGROUP`, `LAMBDA_FUNCTION_NAME`

---

## Cost

Realistically zero on the AWS free tier. S3 storage stays well under 5 GB, Lambda is inside 1 M invocations / 400 K GB-s, EventBridge rules are free, and Athena charges $5/TB scanned — partition projection and Parquet materialization make each query scan a few KB. Metabase runs locally in Docker at no cloud cost.

---

## Extending the pipeline

- Add the OpenWeather forecast endpoint as a second Lambda source.
- Convert raw JSON to Parquet directly in Lambda for even cheaper Athena scans.
- Make `stg_weather_raw` an incremental model (`unique_key = ingested_at + city_name`).
- Send Slack alerts on Lambda errors via CloudWatch alarms + SNS.
- Layer in NOAA public datasets from the AWS Open Data registry for long-range historical comparisons.
- Replace the GitHub Actions dbt scheduler with AWS Step Functions for richer orchestration.
