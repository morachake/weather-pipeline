# AWS Platform

This document covers every AWS service used in the pipeline — what it is, what role it plays here, how the pieces connect, and what you need to know to operate them.

> **No traditional database.** There is no RDS instance, no PostgreSQL server, no MySQL. The "database" in this project is a trio of services: **S3** stores the files, **Glue** stores the schema, and **Athena** runs the SQL. Understanding this separation is the key mental model for working with AWS data lakes.

---

## Services at a glance

```mermaid
flowchart LR
    subgraph compute ["Compute"]
        LF["Lambda\nweather-extract"]
        EB["EventBridge\nScheduler"]
    end
    subgraph storage ["Storage"]
        S3["Amazon S3\nraw + dbt-data\n+ athena-results"]
    end
    subgraph catalog ["Metadata"]
        GC["Glue Data Catalog\nweather_db\nExternal + Managed tables"]
    end
    subgraph query ["Query Engine"]
        ATH["Amazon Athena\nServerless SQL\n(Presto/Trino)"]
    end
    subgraph iam ["Identity"]
        IAM["IAM\nLambda role\ndbt principal"]
    end

    EB -->|"rate(1 hour)"| LF
    LF --> S3
    LF --> GC
    S3 --> ATH
    GC --> ATH
    IAM -.->|"assume role"| LF
    IAM -.->|"access key"| ATH
```

---

## Amazon S3

### What it is

S3 (Simple Storage Service) is AWS's object storage. Objects are stored at *keys* inside *buckets*. There are no directories — the `/` in a key is just a naming convention, but AWS tools present it as a folder tree.

### How it is used here

The pipeline uses a single bucket (e.g. `weather-pipeline-yourname`) with four logical prefixes:

```
s3://weather-pipeline-yourname/
│
├── raw/weather/                          ← Lambda writes NDJSON here
│   └── year=2026/month=05/day=01/
│       └── weather_140000.json
│
├── dbt-staging/                          ← Athena spill location for dbt CREATE TABLE AS
│
├── dbt-data/                             ← dbt writes Parquet output here
│   ├── staging/stg_weather_raw/
│   ├── intermediate/int_daily_averages/
│   ├── intermediate/int_city_comparison/
│   ├── marts/mart_weather_daily/
│   └── marts/mart_city_rankings/
│
└── athena-results/                       ← Athena stores query result CSVs here
```

The Hive-style `year=`/`month=`/`day=` prefixes in the raw layer are the foundation for partition pruning — Athena only reads the objects whose path matches the `WHERE year = ... AND month = ...` filter in your query.

### Cost

Free tier gives 5 GB of storage and 20,000 GET / 2,000 PUT requests per month. A pipeline running hourly writing ~400 records per invocation stays well inside these limits. Storage after a year of daily dbt Parquet outputs is typically a few hundred MB.

### Relevant files

- [`infra/athena_ddl.sql`](../infra/athena_ddl.sql) — declares the S3 location for the external table
- [`infra/render.sh`](../infra/render.sh) — substitutes your real bucket name into template files

---

## AWS Glue Data Catalog

### What it is

The Glue Data Catalog is a fully managed, Hive-compatible metastore. It stores database and table definitions — column names, types, S3 locations, SerDe configuration — but it does not store any data. Think of it as the phonebook that tells Athena "the table called `weather_raw` is at this S3 path and has these columns."

### How it is used here

Everything lives in a single Glue database: `weather_db`.

| Table | Type | Created by | Format |
|-------|------|-----------|--------|
| `weather_raw` | External | Manual DDL via Athena console | Newline-delimited JSON |
| `stg_weather_raw` | Managed | dbt | Parquet |
| `int_daily_averages` | Managed | dbt | Parquet |
| `int_city_comparison` | Managed | dbt | Parquet |
| `mart_weather_daily` | Managed | dbt | Parquet |
| `mart_city_rankings` | Managed | dbt | Parquet |

**External vs managed tables:** An external table's data lives in S3 and persists if you `DROP TABLE` — you only delete the metadata definition. A managed (dbt) table is also in S3, but dbt owns its lifecycle and re-creates it on each `dbt run`.

### Partition projection

Partition projection is a Glue table property that tells Athena how to compute partition paths mathematically, rather than reading a list of partitions stored in Glue. For `weather_raw`:

```sql
-- From infra/athena_ddl.sql
TBLPROPERTIES (
    'projection.enabled'            = 'true',
    'projection.year.type'          = 'integer',
    'projection.year.range'         = '2026,2035',
    'projection.month.type'         = 'integer',
    'projection.month.range'        = '1,12',
    'projection.month.digits'       = '2',
    'projection.day.type'           = 'integer',
    'projection.day.range'          = '1,31',
    'projection.day.digits'         = '2',
    'storage.location.template'     = 's3://weather-pipeline-yourname/raw/weather/year=${year}/month=${month}/day=${day}/'
)
```

**Benefits:**
- No `MSCK REPAIR TABLE` ever needed.
- No Glue crawler is needed (and therefore no crawler cost or delay).
- The Lambda's optional `glue.create_partition` call is a harmless no-op when projection is on — it's kept as a defensive fallback.
- New partitions appear immediately in Athena the moment a file lands in S3.

### Relevant files

- [`infra/athena_ddl.sql`](../infra/athena_ddl.sql) — full DDL for `weather_db` and `weather_raw`

---

## Amazon Athena

### What it is

Athena is a serverless, interactive SQL query service built on Apache Trino (formerly Presto). You point it at S3 data, give it a schema via the Glue catalog, and run standard SQL. There are no servers to provision, no indexes to build, and no data loading step. You pay $5 per TB of data scanned.

### How it is used here

Athena serves two roles:

1. **Ad-hoc queries** — you can query any Glue table from the Athena console or CLI at any time for investigation.
2. **dbt execution engine** — `dbt-athena` compiles SQL models and runs them as `CREATE TABLE AS SELECT` statements against Athena. The results land as Parquet in S3 and are registered back in the Glue catalog.

### Workgroup

The pipeline uses the `primary` workgroup. The workgroup controls where query results are written. Set the result location to `s3://<bucket>/athena-results/` in the Athena console or via the `aws athena update-work-group` CLI command.

### Running queries from the CLI

The helper script [`infra/athena_query.sh`](../infra/athena_query.sh) wraps `aws athena start-query-execution` and polls for the result:

```bash
./infra/athena_query.sh "SELECT COUNT(*) FROM weather_db.weather_raw WHERE year=2026"
./infra/athena_query.sh "SELECT city_name, avg_temp_c FROM weather_db.mart_weather_daily LIMIT 10"
```

### Cost

Partition projection + Parquet materialization makes Athena costs negligible. A query filtered to a single day scans only that day's files (~a few KB of Parquet). The free tier includes 1 TB of scanned data per month.

---

## AWS EventBridge

### What it is

EventBridge (formerly CloudWatch Events) is a serverless event bus. The **Scheduler** feature lets you trigger AWS targets (Lambda, Step Functions, etc.) on a cron or rate expression, with no polling and no always-on infrastructure.

### How it is used here

A single EventBridge rule fires on `rate(1 hour)` and invokes the `weather-extract` Lambda function. The rule and target are defined in [`infra/eventbridge_schedule.json`](../infra/eventbridge_schedule.json):

```json
{
  "Rule": {
    "Name": "weather-extract-hourly",
    "ScheduleExpression": "rate(1 hour)",
    "State": "ENABLED"
  },
  "Target": {
    "Id": "weather-extract-target",
    "Arn": "arn:aws:lambda:REGION:ACCOUNT_ID:function:weather-extract"
  }
}
```

Creating the rule requires granting EventBridge permission to invoke the Lambda:

```bash
aws lambda add-permission \
  --function-name weather-extract \
  --statement-id allow-eventbridge \
  --action lambda:InvokeFunction \
  --principal events.amazonaws.com \
  --source-arn arn:aws:events:us-east-1:ACCOUNT_ID:rule/weather-extract-hourly
```

### Cost

EventBridge rules are free. You are charged only for events delivered, and a single hourly rule delivering to Lambda is within the free tier.

---

## IAM (Identity and Access Management)

### Overview

Two IAM principals are used:

| Principal | Used by | Permissions |
|-----------|---------|-------------|
| `weather-extract-role` | Lambda (assumed at runtime) | S3 PutObject on `raw/`, Glue `create_partition`, CloudWatch Logs |
| dbt user / CI role | dbt locally + GitHub Actions | S3 read+write on `dbt-data/` and `dbt-staging/`, Glue read+write, Athena `StartQueryExecution` |

### Lambda execution role

The role is created with a trust policy that allows the Lambda service to assume it:

```json
// infra/lambda_trust_policy.json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": { "Service": "lambda.amazonaws.com" },
    "Action": "sts:AssumeRole"
  }]
}
```

The permissions policy (`infra/lambda_iam_policy.json`) grants:

- `s3:PutObject` on `arn:aws:s3:::weather-pipeline-yourname/raw/*`
- `glue:GetTable`, `glue:GetPartition`, `glue:CreatePartition` on `weather_db.weather_raw`
- `logs:CreateLogGroup`, `logs:CreateLogStream`, `logs:PutLogEvents`

### dbt / GitHub Actions principal

The dbt permissions policy (`infra/dbt_iam_policy.json`) grants broader access:

- `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` on the whole bucket
- `glue:*` on the `weather_db` database and its tables
- `athena:StartQueryExecution`, `athena:GetQueryExecution`, `athena:GetQueryResults`, `athena:StopQueryExecution`

### Template rendering

The committed JSON files use the placeholder `weather-pipeline-yourname`. Render them with real values before attaching to IAM:

```bash
# Make sure AWS_ACCOUNT_ID is set in your .env, then:
set -a && source .env && set +a
./infra/render.sh
# produces infra/*.local.json  (gitignored)
```

---

## Putting it all together

```mermaid
sequenceDiagram
    participant EB as EventBridge
    participant LF as Lambda
    participant OW as OpenWeather API
    participant S3 as Amazon S3
    participant GL as Glue Catalog
    participant AT as Athena
    participant DBT as dbt

    EB->>LF: Invoke (rate 1 hour)
    LF->>OW: GET /data/2.5/weather (×N cities)
    OW-->>LF: JSON responses
    LF->>S3: PutObject raw/weather/year=.../weather_HHMMSS.json
    LF->>GL: create_partition (idempotent no-op with projection)
    Note over GL,AT: Athena resolves partitions via projection, no MSCK needed
    DBT->>AT: dbt run (CTAS per model)
    AT->>S3: Read raw NDJSON
    AT->>S3: Write Parquet to dbt-data/
    DBT->>GL: Register managed table definitions
```

---

## Related docs

- [Architecture overview](architecture.md)
- [Lambda — extraction detail](lambda.md)
- [dbt — transformation detail](dbt.md)
- [Step-by-step setup with every CLI command](SETUP.md)
