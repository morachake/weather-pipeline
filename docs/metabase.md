# Metabase — Dashboards

This document covers how Metabase is set up in this project, how it connects to Amazon Athena, which tables to build dashboards against, and how to troubleshoot common issues.

---

## What it is

[Metabase](https://www.metabase.com) is an open-source business intelligence tool. It lets you build charts, dashboards, and ad-hoc queries through a point-and-click interface — no frontend code required. In this pipeline Metabase is the final consumer of the data: it connects directly to Amazon Athena (and through Athena to the Glue-cataloged Parquet tables that dbt builds) and serves interactive dashboards.

Metabase runs **locally in Docker**. No data is pushed into Metabase's own storage — every question and dashboard query is executed live against Athena.

---

## Architecture position

```mermaid
flowchart LR
    S3["Amazon S3\nParquet files\ndbt-data/marts/"]
    GC["Glue Data Catalog\nmart_weather_daily\nmart_city_rankings"]
    AT["Amazon Athena\nSQL engine"]
    MB["Metabase\nDocker — localhost:3000\nAthena JDBC"]
    BR["Browser\nhttp://localhost:3000"]

    S3 --> GC
    GC --> AT
    AT -->|"JDBC connection"| MB
    MB --> BR
```

Metabase talks to Athena over JDBC. Athena translates SQL questions into S3 scans, reads the Parquet files, and streams results back to Metabase. No data is duplicated.

---

## Running Metabase

The [`docker-compose.yml`](../docker-compose.yml) at the project root runs Metabase as the only Docker service:

```yaml
services:
  metabase:
    image: metabase/metabase:latest
    container_name: weather-metabase
    ports:
      - "3000:3000"
    environment:
      MB_DB_TYPE: h2
      AWS_ACCESS_KEY_ID: ${AWS_ACCESS_KEY_ID}
      AWS_SECRET_ACCESS_KEY: ${AWS_SECRET_ACCESS_KEY}
      AWS_REGION: ${AWS_REGION:-us-east-1}
    volumes:
      - metabase-data:/metabase-data
    restart: unless-stopped
```

### Start Metabase

```bash
# Load your AWS credentials into the shell environment first
set -a && source .env && set +a

docker compose up -d metabase
```

Open http://localhost:3000. The first startup takes ~60 seconds while Metabase initializes its H2 embedded database.

### Stop Metabase

```bash
docker compose down
```

Your dashboards and question definitions are persisted in the `metabase-data` named volume and survive restarts.

---

## First-run setup wizard

When you visit http://localhost:3000 for the first time you will see a setup wizard. Walk through it:

1. **Create admin account** — choose any email and password.
2. **Add your data** — select **Amazon Athena** as the database type.
3. **Configure the Athena connection** using the values below.

### Athena connection settings

| Field | Value |
|-------|-------|
| Display name | `Weather Pipeline` (or anything) |
| Region | `us-east-1` (or your region) |
| Workgroup | `primary` |
| S3 staging directory | `s3://${S3_BUCKET}/athena-results/` (value from your `.env`) |
| Access key | value of `$AWS_ACCESS_KEY_ID` from your `.env` |
| Secret key | value of `$AWS_SECRET_ACCESS_KEY` from your `.env` |

Click **Save** and then **Explore your data**. Metabase will sync the Glue catalog and show all tables in `weather_db`.

> **Tip:** You can also pass credentials via instance roles if you are running Metabase on EC2. For the Docker-local setup the env vars in `docker-compose.yml` are the simplest approach.

---

## Tables to build dashboards against

Always build dashboards against the **mart layer** tables — they are clean, pre-aggregated, and have the correct column names and types. The raw and staging tables are for debugging only.

| Table | Schema | Best used for |
|-------|--------|--------------|
| `mart_weather_daily` | `weather_db_marts` | Time-series charts, temperature trends, daily summaries |
| `mart_city_rankings` | `weather_db_marts` | Leaderboard tables, ranking charts, "hottest city today" |

> **Note on schema names:** dbt adds a suffix to schema names. Your Glue tables will appear as `weather_db_marts.mart_weather_daily` and `weather_db_marts.mart_city_rankings`. Metabase shows both the database (Athena catalog) and schema in its browser.

---

## Suggested dashboards

### Daily temperature trends

A line chart showing `avg_temp_c` over `observation_date` for a set of cities. Filter by `city_name` using a Metabase dashboard filter. This immediately shows seasonal patterns and city-level differences.

### Temperature anomaly

Plot `temp_diff_from_city_avg_c` from `mart_weather_daily` as a bar or area chart. Positive values mean the day was warmer than the city's historical average; negative means cooler. Good for spotting heatwaves or cold snaps.

### Hottest cities today

A table question on `mart_city_rankings` filtered to `observation_date = today` ordered by `temp_rank_hottest ASC LIMIT 20`. Shows the top 20 hottest cities for the current day.

### Humidity comparison

A grouped bar chart on `mart_weather_daily`, showing `avg_humidity_pct` per city for the last 7 days. Use the Metabase date filter to make it interactive.

### Weather condition distribution

A pie chart on `mart_weather_daily` grouping by `weather_condition` with a count. Shows the proportion of Clear / Clouds / Rain / Thunderstorm observations in your dataset.

---

## How Metabase connects to Athena

```mermaid
sequenceDiagram
    participant User as User (Browser)
    participant MB as Metabase
    participant ATH as Amazon Athena
    participant S3 as Amazon S3
    participant GC as Glue Catalog

    User->>MB: Open dashboard / run question
    MB->>ATH: Execute SQL via JDBC\n(SELECT ... FROM mart_weather_daily)
    ATH->>GC: Look up table location and schema
    GC-->>ATH: s3://bucket/dbt-data/marts/mart_weather_daily/
    ATH->>S3: Read Parquet files (partition-pruned)
    S3-->>ATH: Columnar data
    ATH-->>MB: Result set
    MB-->>User: Rendered chart / table
```

---

## AWS permissions for Metabase

The AWS credentials you supply to Metabase need to be able to:

- `athena:StartQueryExecution`
- `athena:GetQueryExecution`
- `athena:GetQueryResults`
- `s3:GetObject` and `s3:ListBucket` on the entire pipeline bucket
- `s3:PutObject` on the `athena-results/` prefix (Athena writes result CSVs there)
- `glue:GetDatabase`, `glue:GetTables`, `glue:GetTable`

These are a subset of the permissions in [`infra/dbt_iam_policy.json`](../infra/dbt_iam_policy.json). You can use the same dbt credentials for Metabase, or create a dedicated read-only user with just Athena + Glue read access.

---

## Metabase internal database

`MB_DB_TYPE: h2` in `docker-compose.yml` tells Metabase to use an embedded H2 file database for its own metadata (question definitions, dashboards, user accounts). The file is persisted in the `metabase-data` Docker volume.

For a production setup you would point `MB_DB_TYPE` to a managed PostgreSQL instance. For local development H2 is fine — it is lightweight and requires no extra setup.

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---------|-------------|-----|
| Connection test fails in setup wizard | Wrong region, workgroup, or S3 staging path | Double-check all four Athena fields match your `.env` |
| Tables not showing in browser | dbt hasn't run yet; Glue tables don't exist | Run `dbt run` locally and re-sync Metabase |
| Empty query results | No raw data yet; Lambda hasn't run | Invoke Lambda manually: `aws lambda invoke --function-name weather-extract /tmp/out.json` |
| `AccessDenied` on Athena query | Credentials lack S3 read or Athena permissions | Verify IAM policy includes `athena:StartQueryExecution` and S3 read access |
| Metabase won't start | Port 3000 already in use | `lsof -i :3000` then kill the conflicting process |
| Slow queries | No date filter applied; scanning all partitions | Always filter on `observation_date` to take advantage of partition pruning |

---

## Related docs

- [Architecture overview](architecture.md)
- [dbt — building the mart tables](dbt.md)
- [AWS Platform (Athena, IAM)](aws-platform.md)
- [Step-by-step setup walkthrough](SETUP.md)
