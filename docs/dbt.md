# dbt — Transformation Layer

This document covers the dbt project that transforms raw weather JSON into analytics-ready Parquet tables. It explains the project structure, model layers, how dbt connects to Athena, what tests are in place, and how runs are triggered.

---

## What it is

[dbt (data build tool)](https://docs.getdbt.com) is the transformation framework for this pipeline. Instead of writing `CREATE TABLE AS SELECT` statements by hand, you write `.sql` files that dbt compiles and executes against Athena. dbt handles dependency resolution, materialization strategy, documentation, and testing.

The project uses the [`dbt-athena-community`](https://github.com/dbt-athena/dbt-athena) adapter, which compiles dbt SQL to Athena-compatible Presto/Trino syntax and writes results as Parquet files registered in the AWS Glue Data Catalog.

---

## Model layer architecture

```mermaid
flowchart TD
    subgraph raw ["Raw Layer (S3 + Glue)"]
        WR["weather_db.weather_raw\nExternal JSON table\nwritten by Lambda"]
    end

    subgraph staging ["Staging Layer"]
        STG["stg_weather_raw\nCast types + derive\nobservation_date & hour"]
    end

    subgraph intermediate ["Intermediate Layer"]
        IDA["int_daily_averages\nDaily aggregates per city\navg / min / max temp, humidity, wind"]
        ICC["int_city_comparison\nEach day vs city-level\nhistorical averages"]
    end

    subgraph marts ["Mart Layer (dashboard-ready)"]
        MWD["mart_weather_daily\nAll daily metrics\n+ Fahrenheit conversion"]
        MCR["mart_city_rankings\nDaily RANK by temp,\nhumidity, wind speed"]
    end

    WR -->|"{{ source('weather_db', 'weather_raw') }}"| STG
    STG -->|"{{ ref('stg_weather_raw') }}"| IDA
    IDA -->|"{{ ref('int_daily_averages') }}"| ICC
    IDA -->|"{{ ref('int_daily_averages') }}"| MWD
    ICC -->|"{{ ref('int_city_comparison') }}"| MWD
    IDA -->|"{{ ref('int_daily_averages') }}"| MCR
```

All models materialize as **Parquet tables** in S3 and are registered in the Glue catalog. dbt drops and recreates them on each run.

---

## Project structure

```
dbt_weather/
├── dbt_project.yml          ← project config: name, adapter, materialization defaults
├── profiles.yml             ← Athena connection (reads from env vars)
├── packages.yml             ← declares dbt_utils dependency
├── package-lock.yml         ← lockfile for packages
│
├── models/
│   ├── staging/
│   │   ├── sources.yml      ← declares weather_db.weather_raw as a source
│   │   ├── schema.yml       ← column tests for stg_weather_raw
│   │   └── stg_weather_raw.sql
│   ├── intermediate/
│   │   ├── int_daily_averages.sql
│   │   └── int_city_comparison.sql
│   └── marts/
│       ├── schema.yml       ← tests including unique_combination_of_columns
│       ├── mart_weather_daily.sql
│       └── mart_city_rankings.sql
│
├── macros/
│   └── celsius_to_fahrenheit.sql
│
└── tests/
    └── assert_temperature_range.sql
```

---

## Athena connection — profiles.yml

dbt connects to Athena via [`dbt_weather/profiles.yml`](../dbt_weather/profiles.yml). All values are read from environment variables so credentials are never committed:

```yaml
dbt_weather:
  target: dev
  outputs:
    dev:
      type: athena
      s3_staging_dir: "{{ env_var('DBT_S3_STAGING_DIR') }}"   # Athena query result spill
      s3_data_dir:    "{{ env_var('DBT_S3_DATA_DIR') }}"       # where dbt writes Parquet
      region_name:    "{{ env_var('AWS_REGION', 'us-east-1') }}"
      database:       awsdatacatalog                           # always this value for Athena
      schema:         "{{ env_var('DBT_SCHEMA', 'weather_db') }}"
      work_group:     "{{ env_var('ATHENA_WORKGROUP', 'primary') }}"
      threads:        4
      num_retries:    3
    ci:
      # same settings but uses DBT_SCHEMA_CI (weather_db_ci) to isolate CI runs
```

### Required environment variables

| Variable | Example value | Description |
|----------|--------------|-------------|
| `AWS_ACCESS_KEY_ID` | set in `.env` | AWS credentials for the dbt principal |
| `AWS_SECRET_ACCESS_KEY` | set in `.env` | AWS credentials for the dbt principal |
| `AWS_REGION` | `us-east-1` | AWS region |
| `DBT_S3_STAGING_DIR` | `s3://weather-pipeline-yourname/dbt-staging/` | Athena writes temp results here |
| `DBT_S3_DATA_DIR` | `s3://weather-pipeline-yourname/dbt-data/` | dbt writes Parquet output here |
| `DBT_SCHEMA` | `weather_db` | Glue database for all output tables |
| `ATHENA_WORKGROUP` | `primary` | Athena workgroup to run queries in |

Load them from your `.env` file before running dbt locally:

```bash
set -a && source .env && set +a
```

---

## Model details

### stg_weather_raw

**File:** [`models/staging/stg_weather_raw.sql`](../dbt_weather/models/staging/stg_weather_raw.sql)

The staging model reads from the `weather_raw` external source, casts the `ingested_at` string to a proper timestamp, and derives two helper columns used by downstream models:

- `observation_date` — `DATE(from_iso8601_timestamp(ingested_at))`
- `observation_hour` — `HOUR(from_iso8601_timestamp(ingested_at))`

All field names and types are preserved from the Lambda output. This is the single source of truth for all downstream models.

---

### int_daily_averages

**File:** [`models/intermediate/int_daily_averages.sql`](../dbt_weather/models/intermediate/int_daily_averages.sql)

Groups staging observations by `(city_name, observation_date)` and computes:

| Column | Aggregation |
|--------|------------|
| `avg_temp_c` | `AVG(temperature_c)` |
| `min_temp_c` | `MIN(temperature_c)` |
| `max_temp_c` | `MAX(temperature_c)` |
| `avg_humidity_pct` | `AVG(humidity_pct)` |
| `avg_pressure_hpa` | `AVG(pressure_hpa)` |
| `avg_wind_speed_ms` | `AVG(wind_speed_ms)` |
| `observation_count` | `COUNT(*)` |

---

### int_city_comparison

**File:** [`models/intermediate/int_city_comparison.sql`](../dbt_weather/models/intermediate/int_city_comparison.sql)

Joins `int_daily_averages` to a city-level `overall_avg` window (all-time averages per city) and adds:

- `overall_avg_temp_c` — long-run average temperature for the city
- `temp_diff_from_city_avg_c` — today's average minus the long-run average (shows anomalies)
- `total_observations` — total rows ever ingested for the city

---

### mart_weather_daily

The primary dashboard table. Combines `int_daily_averages` and `int_city_comparison`, and adds Fahrenheit columns using the `celsius_to_fahrenheit` macro:

```sql
-- macros/celsius_to_fahrenheit.sql
{% macro celsius_to_fahrenheit(column_name) %}
    ({{ column_name }} * 9.0 / 5.0) + 32
{% endmacro %}
```

Usage in the mart:

```sql
{{ celsius_to_fahrenheit('avg_temp_c') }} as avg_temp_f
```

Schema tests enforce `not_null` on `city_name`, `observation_date`, and `avg_temp_c`, plus a `dbt_utils.unique_combination_of_columns` test on `(city_name, observation_date)`.

---

### mart_city_rankings

Ranks cities each day using Athena's window functions:

```sql
RANK() OVER (PARTITION BY observation_date ORDER BY avg_temp_c DESC)    AS temp_rank_hottest
RANK() OVER (PARTITION BY observation_date ORDER BY avg_humidity_pct DESC) AS humidity_rank
RANK() OVER (PARTITION BY observation_date ORDER BY avg_wind_speed_ms DESC) AS wind_rank
```

This makes it trivial to answer "what were the top 10 hottest cities on a given day?" in Metabase without writing SQL.

---

## Tests

### Schema tests

Defined in `models/staging/schema.yml` and `models/marts/schema.yml`:

- `not_null` on `city_name`, `temperature_c`, `humidity_pct`, `ingested_at`, `observation_date` in staging
- `not_null` on mart columns `city_name`, `observation_date`, `avg_temp_c`
- `dbt_utils.unique_combination_of_columns` on `(city_name, observation_date)` in `mart_weather_daily`

### Singular test

**File:** [`tests/assert_temperature_range.sql`](../dbt_weather/tests/assert_temperature_range.sql)

```sql
select *
from {{ ref('stg_weather_raw') }}
where temperature_c < -90 or temperature_c > 60
```

Any row returned by this query fails the test. The range −90 °C to 60 °C covers all physically possible Earth surface temperatures and will catch API response errors or unit conversion bugs.

---

## Running dbt locally

```bash
# Install deps (once)
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt

# Load environment variables
set -a && source .env && set +a

cd dbt_weather

dbt deps                          # install dbt_utils package
dbt debug --target dev            # verify Athena connection
dbt run --target dev              # build all models
dbt test --target dev             # run all tests
dbt docs generate && dbt docs serve   # browse lineage at http://localhost:8080
```

### Running a single model

```bash
dbt run --select mart_weather_daily
dbt run --select +mart_weather_daily   # include upstream dependencies
```

### Querying the output from Athena

```bash
./infra/athena_query.sh \
  "SELECT city_name, observation_date, avg_temp_c, avg_temp_f
   FROM weather_db.mart_weather_daily
   ORDER BY observation_date DESC, avg_temp_c DESC
   LIMIT 20"
```

---

## Scheduled runs (GitHub Actions)

| Workflow | File | Trigger | Target | What it does |
|----------|------|---------|--------|-------------|
| dbt daily run | [`.github/workflows/dbt_daily.yml`](../.github/workflows/dbt_daily.yml) | Cron `0 6 * * *` + manual | `dev` schema | `dbt deps → dbt run → dbt test` |
| dbt CI | [`.github/workflows/dbt_ci.yml`](../.github/workflows/dbt_ci.yml) | Push / PR to `main` | `ci` schema (`weather_db_ci`) | `dbt deps → dbt compile → dbt test` |

The CI workflow uses a separate schema (`weather_db_ci`) so test runs never write to the production tables. See [`docs/ci-cd.md`](ci-cd.md) for secrets and variable configuration.

---

## dbt_project.yml materialization config

```yaml
# dbt_weather/dbt_project.yml
models:
  dbt_weather:
    +materialized: table
    +format: parquet        # all models write Parquet to S3
    staging:
      +schema: staging
    intermediate:
      +schema: intermediate
    marts:
      +schema: marts
```

The `+schema` setting creates Glue tables in `weather_db_staging`, `weather_db_intermediate`, and `weather_db_marts` namespaces — keeping the Glue catalog organized without separate databases.

---

## Related docs

- [Architecture overview](architecture.md)
- [AWS Platform (Athena + Glue)](aws-platform.md)
- [CI/CD — dbt workflow details](ci-cd.md)
- [Metabase — querying the mart tables](metabase.md)
- [Step-by-step setup walkthrough](SETUP.md)
