# Architecture Overview

This document describes the end-to-end design of the Weather Analytics Pipeline — what each component does, how it connects to the next, and at what cadence everything runs.

---

## What this pipeline does

Every hour, an AWS Lambda function queries the [OpenWeather Current Weather API](https://openweathermap.org/current) for ~400 cities spread across every continent and writes the results as newline-delimited JSON into Amazon S3. Once a day, dbt transforms that raw lake into clean, analytics-ready Parquet tables registered in the AWS Glue Data Catalog. Metabase, running in Docker on your laptop, connects to those tables via Amazon Athena and serves interactive dashboards — no dedicated database server required.

---

## End-to-end data flow

```mermaid
flowchart TD
    OW["OpenWeather API\n(Current Weather endpoint)"]
    EB["EventBridge\nrate(1 hour)"]
    LF["AWS Lambda\nweather-extract\nPython 3.12"]
    S3R["S3 — raw layer\nraw/weather/year=YYYY/month=MM/day=DD/\nnewline-delimited JSON"]
    GC["AWS Glue Data Catalog\nweather_db.weather_raw\nexternal table + partition projection"]
    ATH["Amazon Athena\nServerless SQL engine\nreads S3 via Glue catalog"]
    DBT["dbt-athena\nStaging → Intermediate → Marts\nwrites Parquet back to S3"]
    S3T["S3 — transformed layer\ndbt-data/ staging/ intermediate/ marts/\nParquet files"]
    GCT["Glue Data Catalog\nweather_db.stg_* int_* mart_*\nmanaged tables (dbt-registered)"]
    MB["Metabase\nDocker — localhost:3000\nAthena JDBC driver"]

    EB -->|"triggers every hour"| LF
    LF -->|"HTTPS GET /weather"| OW
    OW -->|"JSON response"| LF
    LF -->|"PutObject (NDJSON)"| S3R
    LF -->|"create_partition (idempotent)"| GC
    S3R -->|"partition projection\n(no crawler needed)"| GC
    GC -->|"table metadata"| ATH
    ATH -->|"SQL reads S3 data"| S3R
    ATH -->|dbt runs queries| DBT
    DBT -->|"Parquet output"| S3T
    DBT -->|"CREATE TABLE in Glue"| GCT
    S3T --> GCT
    GCT -->|"Athena JDBC"| MB
    ATH --> MB
```

---

## Component responsibilities

### OpenWeather API

The upstream data source. The pipeline uses the **Current Weather** endpoint (`/data/2.5/weather`) with `units=metric`. Each request returns one city's temperature, feels-like, humidity, pressure, wind speed/direction, cloud cover, and a weather condition label. The free tier allows 60 calls/minute and 1 million calls/month — well above what this pipeline needs.

City coordinates are stored in [`lambda/cities.json`](../lambda/cities.json), which currently contains ~400 cities across Africa, Europe, the Americas, Asia, the Middle East, and Oceania.

---

### AWS EventBridge (scheduler)

EventBridge provides a serverless cron/rate scheduler. A single rule with `rate(1 hour)` invokes the Lambda automatically every 60 minutes. No infrastructure to maintain — EventBridge rules are free.

The rule definition lives in [`infra/eventbridge_schedule.json`](../infra/eventbridge_schedule.json) for reference. The actual rule is created with the AWS CLI (see [`docs/SETUP.md`](SETUP.md)).

---

### AWS Lambda (extraction)

The Lambda function [`lambda/handler.py`](../lambda/handler.py) is the only compute in the pipeline. On each invocation it:

1. Reads city coordinates from `cities.json`.
2. Calls the OpenWeather API once per city (sequential HTTP, `requests` library).
3. Collects the responses into a list of flat JSON records.
4. Writes one newline-delimited JSON file to S3 under a Hive-style partition prefix.
5. Optionally registers today's partition in the Glue table (idempotent — a no-op when partition projection is enabled).

Runtime: Python 3.12. Memory: 256 MB. Timeout: 60 s. More detail in [`docs/lambda.md`](lambda.md).

---

### Amazon S3 (raw storage)

S3 is the immutable landing zone for every raw record. Files are named by invocation time and organized under Hive-style prefixes:

```
s3://<bucket>/
├── raw/weather/
│   └── year=2026/month=05/day=01/
│       └── weather_140000.json    ← one file per Lambda invocation
├── dbt-staging/                   ← Athena query result cache (temp)
├── dbt-data/                      ← dbt Parquet output
│   ├── staging/stg_weather_raw/
│   ├── intermediate/int_daily_averages/
│   ├── intermediate/int_city_comparison/
│   ├── marts/mart_weather_daily/
│   └── marts/mart_city_rankings/
└── athena-results/                ← Athena query result location
```

Nothing is ever overwritten in the raw layer. Each run appends a new file.

---

### AWS Glue Data Catalog (metadata)

The Glue Data Catalog is a managed Hive-compatible metastore. It stores the schema and location of every table without storing the data itself. Athena uses it to translate SQL table names into S3 prefixes.

Two categories of tables live in the `weather_db` database:

| Type | Example | Who creates it |
|------|---------|----------------|
| External (JSON) | `weather_raw` | Manual DDL (`infra/athena_ddl.sql`) |
| Managed (Parquet) | `stg_weather_raw`, `mart_*` | dbt on each run |

**Partition projection** is enabled on `weather_raw`. This means Athena computes partition paths from a date range formula instead of reading partition metadata from Glue — no `MSCK REPAIR TABLE` is ever needed and new partitions are discovered automatically. See [`docs/aws-platform.md`](aws-platform.md) for a deeper explanation.

---

### Amazon Athena (query engine)

Athena is a serverless, pay-per-scan SQL engine built on Presto/Trino. It reads data directly from S3 using the schema metadata in Glue. There are no servers, no indexes, and no loading step — you run a query, Athena reads the matching S3 objects, and you get results.

Partition pruning (enabled by the Hive-style `year=`/`month=`/`day=` prefixes and partition projection) ensures queries only scan the S3 objects relevant to the date filter, keeping costs near zero.

Athena is also the execution engine for every dbt model — dbt compiles SQL and runs it against Athena, which writes the result as Parquet back to S3.

---

### dbt (transformation)

dbt orchestrates the transformation layer. The project lives in [`dbt_weather/`](../dbt_weather/) and uses the `dbt-athena-community` adapter. All models materialize as **Parquet tables** registered in the Glue catalog.

Three model layers:

```
staging/          stg_weather_raw      ← cast types, derive observation_date/hour
intermediate/     int_daily_averages   ← daily aggregates per city
                  int_city_comparison  ← each day vs city-level historical averages
marts/            mart_weather_daily   ← dashboard-ready, adds °F via macro
                  mart_city_rankings   ← daily RANK() by temp, humidity, wind
```

dbt runs are triggered by GitHub Actions: daily at 06:00 UTC and on every push/PR to `main`. See [`docs/dbt.md`](dbt.md) for a full breakdown.

---

### Metabase (dashboards)

Metabase is an open-source BI tool that runs locally in Docker. It connects to Athena via the official Athena JDBC driver and browses the Glue catalog tables directly — no data is copied into Metabase's own database.

The Docker setup is in [`docker-compose.yml`](../docker-compose.yml). More detail in [`docs/metabase.md`](metabase.md).

---

## Scheduling summary

| Component | Trigger | Frequency |
|-----------|---------|-----------|
| Lambda extraction | EventBridge `rate(1 hour)` | Every hour, 24/7 |
| dbt daily run | GitHub Actions cron `0 6 * * *` | Daily at 06:00 UTC |
| dbt CI checks | GitHub Actions push / PR | On every code change |
| Lambda deploy | GitHub Actions push to `main` (lambda path) | On code change |
| Metabase | Manual `docker compose up` | On demand (local) |

---

## Data freshness

Raw data in S3 is always at most 1 hour old. Mart tables are refreshed once a day (or on-demand by running `dbt run` locally). Metabase queries Athena live — every dashboard query hits the latest Parquet files without any caching layer in between.

---

## Technology choices rationale

| Decision | Why |
|----------|-----|
| Lambda over Airflow | No always-on server; EventBridge handles scheduling; free tier covers 1 M invocations/month |
| S3 + Glue + Athena instead of RDS | Serverless, schema-on-read, pay-per-scan; teaches real AWS data lake patterns |
| Parquet for dbt outputs | 10–100x cheaper Athena scans vs JSON; columnar format is idiomatic for analytics |
| Partition projection | Eliminates need for a Glue crawler or `MSCK REPAIR TABLE`; zero maintenance |
| Metabase over QuickSight | Free and open source; works with any Athena workgroup via JDBC; no per-user pricing |
| GitHub Actions over Step Functions | dbt runs are simple sequential jobs; Actions is free for public repos and needs no extra AWS infra |

---

## Related docs

- [AWS Platform (S3, Glue, Athena, EventBridge, IAM)](aws-platform.md)
- [Lambda — extraction function](lambda.md)
- [dbt — transformation layer](dbt.md)
- [Metabase — dashboards](metabase.md)
- [CI/CD — GitHub Actions](ci-cd.md)
- [Step-by-step setup walkthrough](SETUP.md)
