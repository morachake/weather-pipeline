# Real-Time Weather Analytics Pipeline — AWS Edition

A serverless ELT pipeline running entirely on AWS free-tier services. An hourly
Lambda pulls current weather from the OpenWeather API and lands newline-delimited
JSON in S3. Athena (backed by the Glue Data Catalog) queries it directly. dbt-Athena
transforms the raw lake into Parquet staging / intermediate / mart tables, and
Metabase serves dashboards on top.

## Architecture

```
+--------------+    EventBridge     +-----------+
| OpenWeather  | <----------------- | (rate 1h) |
|     API      |                    +-----+-----+
+------+-------+                          |
       |  HTTPS                           v
       |                            +-----------+
       +--------------------------> |  Lambda   |
                                    | extract   |
                                    +-----+-----+
                                          | newline JSON
                                          v
                              +---------------------------+
                              | S3: raw/weather/year=...  |
                              +-------------+-------------+
                                            |
                              +-------------+-------------+
                              |   Glue Data Catalog       |  <- partition projection
                              |   (weather_db.weather_raw)|
                              +-------------+-------------+
                                            |
                                            v
                                    +---------------+
                                    |   Athena      |
                                    +-------+-------+
                                            |
                                  +---------+---------+
                                  |       dbt         |  (writes Parquet -> S3,
                                  | (dbt-athena)      |   registers in Glue)
                                  +---------+---------+
                                            |
                              S3 dbt-data/ + Glue tables
                                            |
                                            v
                                    +---------------+
                                    |   Metabase    |
                                    |  (Athena JDBC)|
                                    +---------------+
```

- **Extract** — `lambda/handler.py` runs on a `rate(1 hour)` EventBridge schedule
  and writes one JSON file per invocation under
  `s3://<bucket>/raw/weather/year=YYYY/month=MM/day=DD/`.
- **Catalog** — `weather_db.weather_raw` is an external Glue table over those
  files, with partition projection so no `MSCK REPAIR` or crawler is needed.
- **Transform** — `dbt_weather/` builds Parquet `staging`, `intermediate`, and
  `marts` tables back into the same bucket and Glue catalog.
- **Schedule** — Lambda is triggered by EventBridge; dbt is triggered by the
  `dbt daily run` GitHub Actions workflow.
- **Serve** — Metabase (Docker, locally) connects to Athena via JDBC.

## Project layout

```
weather-pipeline/
├── lambda/                       # Extraction code (deployed to AWS Lambda)
│   ├── handler.py
│   ├── cities.json
│   ├── requirements.txt
│   ├── build.sh                  # Builds lambda/dist/weather_extract.zip
│   └── deploy.sh                 # Builds + uploads to AWS Lambda
├── infra/                        # One-time AWS setup artefacts
│   ├── athena_ddl.sql            # Glue DB + raw external table (template)
│   ├── athena_query.sh           # Helper: run a single Athena query via CLI
│   ├── eventbridge_schedule.json # Reference rule + target
│   ├── lambda_iam_policy.json    # Min IAM for the Lambda role (template)
│   ├── lambda_trust_policy.json  # Trust policy for the Lambda role
│   ├── dbt_iam_policy.json       # Min IAM for the dbt user/role (template)
│   └── render.sh                 # Renders *.local.* with values from .env
├── dbt_weather/                  # dbt project (Athena adapter)
│   ├── dbt_project.yml
│   ├── profiles.yml              # Reads from env vars (DBT_S3_*, AWS_REGION, ...)
│   ├── packages.yml              # dbt_utils
│   ├── macros/
│   ├── models/
│   │   ├── staging/              # stg_weather_raw (+ sources.yml + schema.yml)
│   │   ├── intermediate/         # int_daily_averages, int_city_comparison
│   │   └── marts/                # mart_weather_daily, mart_city_rankings
│   └── tests/                    # assert_temperature_range
├── .github/workflows/
│   ├── dbt_ci.yml                # dbt compile + test on PRs (CI schema)
│   ├── dbt_daily.yml             # dbt run + test, scheduled daily
│   └── lambda_deploy.yml         # Builds + ships the Lambda zip on push
├── docker-compose.yml            # Metabase only
├── requirements.txt              # Local dev: dbt-athena, boto3
├── docs/
│   └── SETUP.md                  # Step-by-step build walkthrough
├── .env.example
└── README.md
```

## Prerequisites

- An AWS account (free tier is enough). Enable a billing alarm.
- AWS CLI v2, configured (`aws configure`).
- Python 3.12 or 3.13, plus Docker Desktop.
- A free OpenWeather API key — https://openweathermap.org/api.

> For a step-by-step walkthrough with every command, including the gotchas
> we hit while building this, see [`docs/SETUP.md`](docs/SETUP.md).

## One-time AWS setup

### 1. Create the S3 bucket

Replace `yourname` everywhere.

```bash
aws s3api create-bucket \
  --bucket weather-pipeline-yourname \
  --region us-east-1
```

The Lambda will create the `raw/weather/year=.../month=.../day=.../` prefixes
on demand. You can pre-create `dbt-staging/` and `dbt-data/` if you want.

### 2. Render the infra templates locally

The committed templates use the placeholder `weather-pipeline-yourname` so the
real bucket name never lands in Git. Render local copies (gitignored as
`infra/*.local.*`) using the values in your `.env`:

```bash
# optional: set AWS_ACCOUNT_ID so the IAM policies have the right ARNs
AWS_ACCOUNT_ID=123456789012 ./infra/render.sh
```

This produces:
- `infra/athena_ddl.local.sql`
- `infra/lambda_iam_policy.local.json`
- `infra/dbt_iam_policy.local.json`

Use these `.local.*` files for the next steps.

### 3. Create the Glue database + raw table

Open the Athena console, set its query result location to
`s3://<your-bucket>/athena-results/`, then paste in the contents of
`infra/athena_ddl.local.sql`. Partition projection is enabled, so Athena will
discover new partitions automatically.

### 4. Create the Lambda execution role

```bash
set -a && source .env && set +a

# Create the role with a trust policy that lets Lambda assume it
aws iam create-role \
  --role-name weather-extract-role \
  --assume-role-policy-document file://infra/lambda_trust_policy.local.json \
  --description "Execution role for weather-extract Lambda"

# Attach the inline permissions policy (S3 + Glue + CloudWatch Logs)
aws iam put-role-policy \
  --role-name weather-extract-role \
  --policy-name weather-extract-permissions \
  --policy-document file://infra/lambda_iam_policy.local.json
```

For the user/role dbt runs as (locally and in GitHub Actions), attach
`infra/dbt_iam_policy.local.json`.

### 5. Build + deploy the Lambda

```bash
# Build the deployment zip
./lambda/build.sh

# IAM role propagation can take a few seconds — sleep before create-function
sleep 10

aws lambda create-function \
  --function-name weather-extract \
  --runtime python3.12 \
  --role "arn:aws:iam::${AWS_ACCOUNT_ID}:role/weather-extract-role" \
  --handler handler.lambda_handler \
  --timeout 60 \
  --memory-size 256 \
  --zip-file fileb://lambda/dist/weather_extract.zip \
  --environment "Variables={OPENWEATHER_API_KEY=${OPENWEATHER_API_KEY},S3_BUCKET=${S3_BUCKET},GLUE_DATABASE=weather_db,GLUE_TABLE=weather_raw,REGISTER_PARTITIONS=true}"

# Subsequent updates
./lambda/deploy.sh
```

### 6. Schedule it with EventBridge

```bash
aws events put-rule \
  --name weather-extract-hourly \
  --schedule-expression 'rate(1 hour)' \
  --state ENABLED

aws lambda add-permission \
  --function-name weather-extract \
  --statement-id allow-eventbridge \
  --action lambda:InvokeFunction \
  --principal events.amazonaws.com \
  --source-arn arn:aws:events:us-east-1:ACCOUNT_ID:rule/weather-extract-hourly

aws events put-targets \
  --rule weather-extract-hourly \
  --targets "Id=1,Arn=arn:aws:lambda:us-east-1:ACCOUNT_ID:function:weather-extract"
```

Trigger a first run manually to verify:

```bash
aws lambda invoke --function-name weather-extract /tmp/out.json && cat /tmp/out.json
aws s3 ls "s3://${S3_BUCKET}/raw/weather/" --recursive
```

## Running dbt locally

```bash
cp .env.example .env       # then edit values
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Load env vars (or use direnv / dotenv-cli)
set -a && source .env && set +a

cd dbt_weather
dbt deps
dbt run
dbt test
dbt docs generate && dbt docs serve
```

dbt writes Parquet files to `s3://.../dbt-data/<schema>/<model>/` and registers
each model as a Glue table you can query from Athena, e.g.:

```sql
SELECT * FROM weather_db.mart_weather_daily ORDER BY observation_date DESC LIMIT 50;
```

## Data model

| Layer        | Table                                | Materialization | Notes                                                  |
|--------------|--------------------------------------|-----------------|--------------------------------------------------------|
| Source       | `weather_db.weather_raw`             | External (JSON) | Raw Lambda output, partitioned by year/month/day       |
| Staging      | `weather_db.stg_weather_raw`         | Parquet table   | Typed columns + observation_date / hour                |
| Intermediate | `weather_db.int_daily_averages`      | Parquet table   | Daily aggregates per city                              |
| Intermediate | `weather_db.int_city_comparison`    | Parquet table   | Each day vs each city's overall averages               |
| Mart         | `weather_db.mart_weather_daily`      | Parquet table   | Includes Fahrenheit via `celsius_to_fahrenheit` macro  |
| Mart         | `weather_db.mart_city_rankings`      | Parquet table   | Daily ranks by temperature, humidity, wind             |

## Tests

- Schema tests on staging and mart columns (`not_null`, uniqueness).
- Custom singular test `tests/assert_temperature_range.sql` flags any reading
  outside −90 °C to 60 °C.

## Metabase

```bash
docker compose up -d metabase
# http://localhost:3000
```

In the setup wizard pick **Athena** as the database. You'll need:

- AWS access key + secret (or instance role if you swap to ECS/EC2 later)
- Region: `us-east-1` (or wherever you deployed)
- S3 staging dir: `s3://weather-pipeline-yourname/athena-results/`
- Workgroup: `primary`

Build dashboards against the mart tables: daily temperature trends per city,
humidity comparison, wind ranking, and weather-condition distribution.

## CI/CD

Three workflows under `.github/workflows/`:

| Workflow            | Trigger                       | What it does                                  |
|---------------------|-------------------------------|-----------------------------------------------|
| `dbt_ci.yml`        | push / PR to `main`           | `dbt deps`, `compile`, and `test` on CI schema |
| `dbt_daily.yml`     | cron `0 6 * * *` + manual     | `dbt deps`, `run`, `test` on prod schema      |
| `lambda_deploy.yml` | push to `main` (`lambda/**`)  | Rebuilds the zip and updates the Lambda       |

Required GitHub secrets / variables:

- Secrets: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`
- Variables: `AWS_REGION`, `DBT_S3_STAGING_DIR`, `DBT_S3_DATA_DIR`,
  `ATHENA_WORKGROUP`, `LAMBDA_FUNCTION_NAME`

## Cost

Realistically zero. S3 storage stays under the 5 GB free tier, Lambda is well
inside 1 M requests / 400 K GB-s, EventBridge rules are free, and Athena
charges by scanned bytes — partition projection means each query reads only the
day(s) you filter for.

## Extending

- Add the OpenWeather forecast endpoint as a second source.
- Convert raw JSON to Parquet directly in the Lambda for cheaper queries.
- Make `stg_weather_raw` incremental (`unique_key=ingested_at + city_name`).
- Send Slack alerts on Lambda errors via CloudWatch alarms.
- Layer in NOAA public datasets via the AWS Open Data registry for long-range
  comparisons.
