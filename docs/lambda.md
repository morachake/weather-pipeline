# Lambda — Weather Extraction Function

This document covers the `weather-extract` Lambda function in detail: what it does, how it is structured, how to deploy and update it, and how to operate it in production.

---

## What it is

`weather-extract` is a Python 3.12 AWS Lambda function that runs every hour. On each invocation it calls the [OpenWeather Current Weather API](https://openweathermap.org/current) for every city in its city list, flattens the API responses into a uniform JSON schema, and writes one newline-delimited JSON (NDJSON) file to Amazon S3. It is the **only compute** in the extraction layer — no servers, no containers, no Airflow workers.

---

## Invocation flow

```mermaid
flowchart TD
    EB["EventBridge\nrate(1 hour)"]
    LH["lambda_handler\nentry point"]
    LC["load_cities\nreads cities.json"]
    FW["fetch_weather\nHTTPS GET per city"]
    OW["OpenWeather API\n/data/2.5/weather"]
    WR["write NDJSON to S3\nPutObject"]
    RP["register_partition_if_needed\nGlue create_partition\n(idempotent no-op with projection)"]
    CW["CloudWatch Logs\nautomatically captured"]

    EB --> LH
    LH --> LC
    LH --> FW
    FW -->|"lat + lon + API key"| OW
    OW -->|"JSON response"| FW
    FW -->|"flat record dict"| LH
    LH --> WR
    LH --> RP
    LH -.->|"logs at INFO level"| CW
```

---

## Source files

| File | Purpose |
|------|---------|
| [`lambda/handler.py`](../lambda/handler.py) | All Lambda logic — fetch, flatten, write, register |
| [`lambda/cities.json`](../lambda/cities.json) | ~400 cities with lat/lon coordinates |
| [`lambda/requirements.txt`](../lambda/requirements.txt) | Runtime dependencies (`requests`, `boto3`) |
| [`lambda/build.sh`](../lambda/build.sh) | Packages handler + deps into `lambda/dist/weather_extract.zip` |
| [`lambda/deploy.sh`](../lambda/deploy.sh) | Runs `build.sh` then calls `aws lambda update-function-code` |

---

## Environment variables

All configuration is injected via Lambda environment variables — no hardcoded values exist in the code.

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `OPENWEATHER_API_KEY` | Yes | — | API key from [openweathermap.org](https://openweathermap.org/api) |
| `S3_BUCKET` | Yes | — | Bucket name (e.g. `weather-pipeline-yourname`) |
| `GLUE_DATABASE` | No | `weather_db` | Glue database to register partitions in |
| `GLUE_TABLE` | No | `weather_raw` | Glue table to register partitions against |
| `REGISTER_PARTITIONS` | No | `true` | Set to `false` to skip the `create_partition` call |

Set these when creating or updating the function:

```bash
set -a && source .env && set +a

aws lambda update-function-configuration \
  --function-name weather-extract \
  --environment "Variables={
    OPENWEATHER_API_KEY=${OPENWEATHER_API_KEY},
    S3_BUCKET=${S3_BUCKET},
    GLUE_DATABASE=weather_db,
    GLUE_TABLE=weather_raw,
    REGISTER_PARTITIONS=true
  }"
```

---

## Data written to S3

Each invocation writes a single NDJSON file. Each line is one city's observation:

```
s3://<bucket>/raw/weather/year=2026/month=05/day=01/weather_140000.json
```

Example record (one line in the file):

```json
{
  "city_name": "Nairobi",
  "temperature_c": 19.4,
  "feels_like_c": 19.1,
  "humidity_pct": 72,
  "pressure_hpa": 1018,
  "wind_speed_ms": 3.1,
  "wind_deg": 180,
  "cloud_cover_pct": 40,
  "weather_condition": "Clouds",
  "weather_description": "scattered clouds",
  "ingested_at": "2026-05-01T14:00:03.421819+00:00"
}
```

The file is named `weather_HHMMSS.json` where `HHMMSS` is the UTC invocation time. Files are never overwritten — each run appends a new object to S3.

### Why NDJSON?

NDJSON (one JSON object per line) works natively with the Glue `JsonSerDe` and is simpler to append than a JSON array. Athena reads each line as one row.

---

## City list

`cities.json` contains ~400 cities across Africa, Europe, the Americas, the Middle East, South/Southeast Asia, and Oceania. Each entry is:

```json
{ "name": "Nairobi", "lat": -1.2921, "lon": 36.8219 }
```

To add or remove cities, edit [`lambda/cities.json`](../lambda/cities.json) and redeploy. The file is bundled into the Lambda zip at build time.

---

## Deployment

### First-time deploy

```bash
# 1. Build the zip
./lambda/build.sh
# -> lambda/dist/weather_extract.zip

# 2. Create the function (replace ARN placeholders)
aws lambda create-function \
  --function-name weather-extract \
  --runtime python3.12 \
  --role "arn:aws:iam::${AWS_ACCOUNT_ID}:role/weather-extract-role" \
  --handler handler.lambda_handler \
  --timeout 60 \
  --memory-size 256 \
  --zip-file fileb://lambda/dist/weather_extract.zip \
  --environment "Variables={OPENWEATHER_API_KEY=${OPENWEATHER_API_KEY},S3_BUCKET=${S3_BUCKET},GLUE_DATABASE=weather_db,GLUE_TABLE=weather_raw,REGISTER_PARTITIONS=true}"
```

### Subsequent updates

```bash
./lambda/deploy.sh
```

`deploy.sh` calls `build.sh` and then runs `aws lambda update-function-code`. For CI-driven deploys, the same logic is wired into [`.github/workflows/lambda_deploy.yml`](../.github/workflows/lambda_deploy.yml) and triggers automatically on every push to `main` that touches the `lambda/` directory.

### Build internals

`build.sh` uses pip's `--platform manylinux2014_x86_64 --only-binary=:all:` flags to download Linux-compatible wheels even when building on macOS. This ensures `requests` and any other compiled dependencies work in the Lambda x86_64 execution environment.

---

## Operations

### Manual invocation (test run)

```bash
aws lambda invoke \
  --function-name weather-extract \
  /tmp/out.json

cat /tmp/out.json
# {"statusCode": 200, "records_written": 400, "s3_key": "raw/weather/year=2026/..."}
```

### Verify output in S3

```bash
aws s3 ls "s3://${S3_BUCKET}/raw/weather/" --recursive | tail -5
```

### View logs

Lambda logs go to CloudWatch Logs automatically under the log group `/aws/lambda/weather-extract`. View recent logs:

```bash
aws logs tail /aws/lambda/weather-extract --since 1h --follow
```

---

## Error handling

### Per-city failures

The handler catches `requests.RequestException` per city and logs the error at `ERROR` level, then continues to the next city. A single API timeout does not abort the whole invocation. If *all* cities fail, the handler returns `statusCode: 204` and writes nothing to S3.

### Partition registration failures

A failed `glue.create_partition` call is logged at `ERROR` level but does not raise — the Lambda still returns success because the raw file was already written. Partition projection means the data is still queryable from Athena even if partition registration fails.

### Common failure modes

| Symptom | Likely cause | Fix |
|---------|-------------|-----|
| `KeyError: 'OPENWEATHER_API_KEY'` | Environment variable not set | Add to Lambda configuration |
| `HTTP 401` from OpenWeather | Invalid or expired API key | Regenerate key at openweathermap.org |
| `AccessDenied` on S3 PutObject | Lambda role missing S3 permission | Re-attach `lambda_iam_policy.json` |
| `EntityNotFoundException` from Glue | Glue table not yet created | Run the DDL in `infra/athena_ddl.sql` first |
| Timeout (> 60 s) | Too many cities / slow network | Reduce city count or increase timeout to 120 s |

---

## IAM role

The Lambda assumes the `weather-extract-role` IAM role at runtime. The minimum required permissions are:

```
s3:PutObject         on arn:aws:s3:::weather-pipeline-yourname/raw/*
glue:GetTable        on weather_db / weather_raw
glue:GetPartition    on weather_db / weather_raw
glue:CreatePartition on weather_db / weather_raw
logs:CreateLogGroup
logs:CreateLogStream
logs:PutLogEvents
```

The policy template is [`infra/lambda_iam_policy.json`](../infra/lambda_iam_policy.json). Render it with your real account and bucket before attaching:

```bash
set -a && source .env && set +a
./infra/render.sh
aws iam put-role-policy \
  --role-name weather-extract-role \
  --policy-name weather-extract-permissions \
  --policy-document file://infra/lambda_iam_policy.local.json
```

---

## Related docs

- [Architecture overview](architecture.md)
- [AWS Platform (S3, Glue, Athena, EventBridge)](aws-platform.md)
- [CI/CD — automated Lambda deploys](ci-cd.md)
- [Step-by-step setup walkthrough](SETUP.md)
