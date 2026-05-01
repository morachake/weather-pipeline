# Setup Walkthrough — AWS Edition

This is the actual command-by-command path used to build this pipeline on AWS.
It captures every step exercised end-to-end, including the small gotchas that
aren't obvious from the architectural docs.

If you're starting fresh, follow it top to bottom. If something here drifts
from the high-level architecture, the [`README.md`](../README.md) is the
source of truth for "what this pipeline is"; this file is the source of truth
for "how it was actually wired up".

> **Conventions used below**
> - All values like `${S3_BUCKET}`, `${AWS_ACCOUNT_ID}`, `${OPENWEATHER_API_KEY}` are read from your `.env` file after `set -a; source .env; set +a`.
> - Region: `us-east-1` — replace with your own region if different.
> - Never commit real bucket names, account IDs, or API keys. Use `.env` (gitignored) or your shell environment.

---

## 0. Prerequisites

- AWS account + AWS CLI v2 configured (`aws configure`)
- Python 3.13 (or 3.12) and `python3 -m venv` working
- Docker Desktop (for Metabase later)
- An OpenWeather API key — https://openweathermap.org/api

Verify your CLI is pointed at the right account:

```bash
aws sts get-caller-identity
```

You want the `Account` field to match the one you'll wire into `.env` next.

---

## 1. Project bootstrap

```bash
cp .env.example .env
# Edit .env — fill in real values for:
#   OPENWEATHER_API_KEY
#   AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY  (or leave blank if using `aws configure`)
#   AWS_REGION
#   AWS_ACCOUNT_ID                              <-- 12-digit account id
#   S3_BUCKET                                   <-- must be globally unique
#   DBT_S3_STAGING_DIR / DBT_S3_DATA_DIR        <-- match your bucket
```

> **Gotcha #1.** `AWS_ACCOUNT_ID` is referenced by `aws lambda create-function`
> and the policy ARNs. If it's missing, the CLI silently expands `${AWS_ACCOUNT_ID}`
> to empty and you'll get errors like:
> ```
> Value 'arn:aws:iam:::role/...' at 'role' failed to satisfy constraint:
> Member must satisfy regular expression pattern: arn:...iam::\d{12}:role/...
> ```
> Get it with `aws sts get-caller-identity --query Account --output text`.

Then create a venv and install local dev deps:

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
dbt --version
```

You should see `dbt-core 1.9.x` and `dbt-athena 1.9.5`.

> **Gotcha #2.** Don't pin `dbt-athena-community==1.7.x` on Python 3.13 —
> dbt-core 1.7 has no 3.13 wheel and pip will refuse to resolve. Stay on the
> 1.9 line, or downgrade to Python 3.12 if you specifically need 1.7.

---

## 2. Create the S3 bucket

```bash
set -a && source .env && set +a

aws s3api create-bucket \
  --bucket "${S3_BUCKET}" \
  --region "${AWS_REGION}"

aws s3 ls    # verify
```

The Lambda will create `raw/weather/year=…/month=…/day=…/` prefixes on demand.
You can pre-create `dbt-staging/`, `dbt-data/`, and `athena-results/` if you
like, but it isn't required.

---

## 3. Render infra templates locally

The committed templates use the placeholder `weather-pipeline-yourname` so the
real bucket name and account id never end up in Git. Render local copies
(gitignored as `infra/*.local.*`):

```bash
./infra/render.sh
```

That produces:

```
infra/
├── athena_ddl.local.sql
├── lambda_iam_policy.local.json
├── lambda_trust_policy.local.json
└── dbt_iam_policy.local.json
```

> **Gotcha #3.** IAM rejects unknown JSON fields. The committed templates have
> NO `_comment` keys for that reason — comments live in this doc instead.

---

## 4. Create the Lambda execution role

```bash
set -a && source .env && set +a

aws iam create-role \
  --role-name weather-extract-role \
  --assume-role-policy-document file://infra/lambda_trust_policy.local.json \
  --description "Execution role for weather-extract Lambda"

aws iam put-role-policy \
  --role-name weather-extract-role \
  --policy-name weather-extract-permissions \
  --policy-document file://infra/lambda_iam_policy.local.json
```

The trust policy lets `lambda.amazonaws.com` assume the role; the inline
permissions policy grants `s3:PutObject` on `raw/*`, the Glue partition
verbs on `weather_db.weather_raw`, and CloudWatch Logs writes.

Verify:

```bash
aws iam list-role-policies --role-name weather-extract-role
# -> { "PolicyNames": ["weather-extract-permissions"] }
```

---

## 5. Build and deploy the Lambda

```bash
./lambda/build.sh
ls -lh lambda/dist/weather_extract.zip   # ~1 MB, contains handler.py + cities.json + requests/
```

> **Gotcha #4.** `build.sh` installs the dependencies with
> `--platform manylinux2014_x86_64 --python-version 3.12 --only-binary=:all:`.
> This produces wheels that match the Lambda runtime, even when you build on
> macOS arm64. If you skip the platform flag you'll ship a darwin wheel and
> the Lambda will fail to import `requests` at runtime.

Create the function:

```bash
set -a && source .env && set +a

# IAM role propagation can take a few seconds; sleep before create-function.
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

aws lambda wait function-active --function-name weather-extract
```

Smoke-test:

```bash
aws lambda invoke --function-name weather-extract /tmp/out.json && cat /tmp/out.json
# -> {"statusCode": 200, "records_written": 8, "s3_key": "raw/weather/year=YYYY/month=MM/day=DD/weather_HHMMSS.json"}

aws s3 ls "s3://${S3_BUCKET}/raw/weather/" --recursive
```

For subsequent code changes:

```bash
./lambda/deploy.sh   # rebuilds the zip and runs aws lambda update-function-code
```

---

## 6. Schedule the Lambda with EventBridge

```bash
set -a && source .env && set +a

# 1. Create the cron rule
aws events put-rule \
  --name weather-extract-hourly \
  --schedule-expression 'rate(1 hour)' \
  --state ENABLED

# 2. Allow EventBridge to invoke the function (idempotent: re-running fails
#    with ResourceConflictException, which is harmless — see Gotcha #5).
aws lambda add-permission \
  --function-name weather-extract \
  --statement-id allow-eventbridge \
  --action lambda:InvokeFunction \
  --principal events.amazonaws.com \
  --source-arn "arn:aws:events:${AWS_REGION}:${AWS_ACCOUNT_ID}:rule/weather-extract-hourly"

# 3. Wire the rule to the Lambda
aws events put-targets \
  --rule weather-extract-hourly \
  --targets "Id=1,Arn=arn:aws:lambda:${AWS_REGION}:${AWS_ACCOUNT_ID}:function:weather-extract"
```

> **Gotcha #5.** `add-permission` is not idempotent. If you re-run setup
> you'll see:
> ```
> ResourceConflictException: The statement id (allow-eventbridge) provided
> already exists. Please provide a new statement id, or remove the existing
> statement.
> ```
> That's safe — the permission is already there. Skip that command and run
> `put-targets` directly, or first call
> `aws lambda remove-permission --function-name weather-extract --statement-id allow-eventbridge`
> if you want a fully clean re-apply.

Verify everything:

```bash
aws events describe-rule --name weather-extract-hourly \
  --query '{Name:Name,State:State,Schedule:ScheduleExpression}'

aws events list-targets-by-rule --rule weather-extract-hourly \
  --query 'Targets[].{Id:Id,Arn:Arn}'
```

After roughly an hour, you should see additional `weather_HHMMSS.json` files
in `s3://$S3_BUCKET/raw/weather/...`.

---

## 7. Create the Glue database + raw table via Athena

We use a small helper, [`infra/athena_query.sh`](../infra/athena_query.sh),
that wraps `aws athena start-query-execution` with workgroup, results-bucket,
and polling:

```bash
# A. Create the database
./infra/athena_query.sh "CREATE DATABASE IF NOT EXISTS weather_db
  COMMENT 'Weather analytics pipeline'
  LOCATION 's3://${S3_BUCKET}/'"

# B. Create the external table (one statement; the helper feeds the file).
#    Source: infra/athena_ddl.local.sql (everything after the CREATE DATABASE).
./infra/athena_query.sh -f infra/athena_ddl.local.sql
# -> Athena will fail because the file has TWO statements; split it as below.
```

> **Gotcha #6.** `aws athena start-query-execution` accepts ONE statement
> per call. Run the `CREATE DATABASE` and `CREATE EXTERNAL TABLE` separately,
> not together. The render output `infra/athena_ddl.local.sql` is meant for
> the Athena console, where multi-statement is fine.

Single-statement variant for the table:

```bash
./infra/athena_query.sh -f - <<'SQL'
CREATE EXTERNAL TABLE IF NOT EXISTS weather_db.weather_raw (
    city_name           STRING,
    temperature_c       DOUBLE,
    feels_like_c        DOUBLE,
    humidity_pct        INT,
    pressure_hpa        INT,
    wind_speed_ms       DOUBLE,
    wind_deg            INT,
    cloud_cover_pct     INT,
    weather_condition   STRING,
    weather_description STRING,
    ingested_at         STRING
)
PARTITIONED BY (year INT, month INT, day INT)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
WITH SERDEPROPERTIES ('ignore.malformed.json' = 'true')
LOCATION 's3://${S3_BUCKET}/raw/weather/'
TBLPROPERTIES (
    'classification' = 'json',
    'projection.enabled' = 'true',
    'projection.year.type' = 'integer',  'projection.year.range' = '2026,2035',
    'projection.month.type' = 'integer', 'projection.month.range' = '1,12', 'projection.month.digits' = '2',
    'projection.day.type' = 'integer',   'projection.day.range' = '1,31',   'projection.day.digits' = '2',
    'storage.location.template' = 's3://${S3_BUCKET}/raw/weather/year=${year}/month=${month}/day=${day}/'
)
SQL
```

Smoke test:

```bash
./infra/athena_query.sh "SELECT COUNT(*) FROM weather_db.weather_raw"
# -> some row count > 0; partition projection finds new partitions automatically

./infra/athena_query.sh "SELECT city_name, temperature_c, weather_condition, ingested_at
                         FROM weather_db.weather_raw
                         WHERE year = 2026
                         ORDER BY ingested_at DESC, city_name
                         LIMIT 8"
```

> **Gotcha #7.** Partition projection means **no** `MSCK REPAIR TABLE` and
> **no** Glue crawler is needed. The Lambda still calls `glue.create_partition`
> as a defensive measure (controlled by `REGISTER_PARTITIONS=true`); with
> projection on, that call is a harmless no-op.

---

## 8. Run dbt locally

```bash
set -a && source .env && set +a
source venv/bin/activate

cd dbt_weather
dbt deps
dbt debug --target dev      # confirms Athena connection works
dbt run --target dev
dbt test --target dev
dbt docs generate && dbt docs serve   # browse the lineage at http://localhost:8080
```

dbt writes Parquet to `s3://${S3_BUCKET}/dbt-data/<schema>/<model>/` and
registers each model as a Glue table you can query from Athena, e.g.:

```bash
./infra/athena_query.sh "SELECT * FROM weather_db.mart_weather_daily
                         ORDER BY observation_date DESC LIMIT 10"
```

---

## 9. Bring up Metabase

```bash
docker compose up -d metabase
# -> http://localhost:3000
```

In the setup wizard pick **Athena** as the database. Connection settings:

| Field                 | Value                                                  |
|-----------------------|--------------------------------------------------------|
| Region                | `us-east-1`                                            |
| Workgroup             | `primary`                                              |
| S3 staging directory  | `s3://${S3_BUCKET}/athena-results/`                    |
| Access key / Secret   | from `.env` (or attach an IAM role on the host)        |

Build dashboards on top of `mart_weather_daily` and `mart_city_rankings`.

---

## 10. CI/CD on GitHub Actions

Three workflows under `.github/workflows/`:

| Workflow            | Trigger                       | What it does                                       |
|---------------------|-------------------------------|----------------------------------------------------|
| `dbt_ci.yml`        | push / PR to `main`           | `dbt deps`, `compile`, `test` on the CI schema     |
| `dbt_daily.yml`     | cron `0 6 * * *` + manual run | `dbt deps`, `run`, `test` on the prod schema       |
| `lambda_deploy.yml` | push to `main` (`lambda/**`)  | Rebuilds the zip and runs `update-function-code`   |

Required GitHub secrets:

- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY`

Required GitHub repository variables:

- `AWS_REGION`
- `DBT_S3_STAGING_DIR`
- `DBT_S3_DATA_DIR`
- `ATHENA_WORKGROUP`
- `LAMBDA_FUNCTION_NAME` (e.g. `weather-extract`)

The CI Athena profile uses a separate `weather_db_ci` schema so it never
touches prod tables.

---

## Operational cheatsheet

```bash
# Manually run an extraction
aws lambda invoke --function-name weather-extract /tmp/out.json && cat /tmp/out.json

# See the last 10 minutes of Lambda logs
aws logs tail /aws/lambda/weather-extract --since 10m --follow

# Pause / resume the schedule
aws events disable-rule --name weather-extract-hourly
aws events enable-rule  --name weather-extract-hourly

# Rerun dbt on demand from your laptop
( cd dbt_weather && dbt run && dbt test )

# Re-render infra templates after editing .env
./infra/render.sh

# Run any Athena query
./infra/athena_query.sh "SELECT COUNT(*) FROM weather_db.mart_weather_daily"

# Tear it all down (CAREFUL — irreversible)
aws events remove-targets --rule weather-extract-hourly --ids 1
aws events delete-rule --name weather-extract-hourly
aws lambda delete-function --function-name weather-extract
aws iam delete-role-policy --role-name weather-extract-role --policy-name weather-extract-permissions
aws iam delete-role --role-name weather-extract-role
aws s3 rb "s3://${S3_BUCKET}" --force
./infra/athena_query.sh "DROP TABLE IF EXISTS weather_db.weather_raw"
./infra/athena_query.sh "DROP DATABASE IF EXISTS weather_db CASCADE"
```

---

## Gotchas index (quick reference)

| #  | Symptom                                                                | Fix                                                                                        |
|----|-------------------------------------------------------------------------|--------------------------------------------------------------------------------------------|
| 1  | `arn:aws:iam:::role/…` validation error from `lambda create-function`   | `AWS_ACCOUNT_ID` not set in `.env`                                                         |
| 2  | `ResolutionImpossible` for `dbt-athena-community==1.7.x` on Python 3.13 | Use the 1.9 line, or drop to Python 3.12                                                   |
| 3  | `MalformedPolicyDocument: Unknown field _comment`                       | Strip `_comment` keys from any IAM JSON before passing it to AWS                           |
| 4  | Lambda crashes with `ImportError: requests`                             | Build with `--platform manylinux2014_x86_64 --only-binary=:all:` (already done in build.sh) |
| 5  | `ResourceConflictException` on re-running `lambda add-permission`       | Statement already exists; skip the call or `remove-permission` first                       |
| 6  | Athena complains about multiple statements                              | `start-query-execution` is one statement at a time; split the file                         |
| 7  | New partitions don't show up in Athena                                  | Already handled by partition projection (no `MSCK REPAIR` needed)                          |
