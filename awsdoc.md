# Real-Time Weather Analytics Pipeline — AWS Edition

## The AWS free stack

The entire pipeline runs on AWS free tier services with one adjustment. Redshift does not have a permanent free tier, so we use a combination of S3 and Athena as the data warehouse layer instead. This actually teaches you more about how AWS data engineering works in practice, because S3 plus Athena plus Glue is the standard pattern for data lakes at most AWS shops.

**OpenWeather API** remains the data source. Free tier gives you 60 calls per minute and 1,000,000 calls per month. No credit card. Sign up at openweathermap.org.

**Amazon S3** is the data lake storage. The AWS free tier includes 5 GB of standard storage, 20,000 GET requests, and 2,000 PUT requests per month for the first 12 months. Weather JSON files are tiny, so 5 GB is more than enough for months of hourly data across dozens of cities.

**AWS Glue Data Catalog** is the metadata layer. It stores table definitions and schemas so that Athena knows how to query your S3 files. The free tier includes 1 million objects stored and 1 million requests per month. You will not come close to these limits.

**Amazon Athena** is the query engine. Athena lets you run SQL directly against files in S3. You pay $5 per TB of data scanned. For this project, you will scan kilobytes to megabytes of data. Your monthly bill will be fractions of a cent, effectively zero. Athena also has a free tier of sorts. If you use columnar formats like Parquet and partition your data, scans are tiny.

**AWS Lambda** replaces Airflow for extraction. Lambda's free tier includes 1 million requests and 400,000 GB-seconds of compute per month, permanently. Your weather extraction function will run once per hour for 8 cities. That is 8,760 invocations per year, nowhere near the limit.

**Amazon EventBridge** schedules the Lambda function. EventBridge rules are free. You create a rule that triggers your Lambda every hour.

**dbt Core** runs locally and targets Athena through the dbt-athena adapter. dbt Core is open source and free. You run transformations from your local machine or from a GitHub Actions runner.

**Metabase** runs locally in Docker and connects to Athena via its JDBC driver. Open source and free.

**GitHub Actions** handles CI/CD. Free tier gives you 2,000 minutes per month.

**Docker** runs Metabase locally. Free and open source.

Estimated monthly cost for this entire stack on AWS is under $0.10. Realistically zero.

---

## How the AWS architecture differs from GCP

The GCP version used BigQuery as a single system for storage and compute. The AWS version separates these concerns, which is actually more representative of how most AWS data platforms are built in production.

S3 is the storage layer. All data lands in S3 as files, organized into prefixes by date and stage. Raw JSON goes into one prefix. Cleaned Parquet goes into another. Mart-level aggregated Parquet goes into a third.

Glue Data Catalog provides the schema layer. It tells Athena which files in S3 belong to which tables, what the columns are, and how the data is partitioned. You define tables in the Glue catalog either manually through the console, through a Glue crawler, or through dbt.

Athena provides the query layer. It reads the schema from Glue, scans the files in S3, and returns results. There is no cluster to manage, no infrastructure to provision. You write SQL and get answers.

Lambda provides the compute layer for extraction. Instead of running Airflow on a server, you write a Python function that AWS runs for you. No servers to manage, no Docker containers to maintain.

dbt connects to Athena and writes its transformed output back to S3 as new Parquet tables registered in Glue. The staging, intermediate, and mart layers all live as separate S3 prefixes with corresponding Glue table definitions.

---

## Step-by-step build

### Step 1 — Set up your AWS account

Sign up for an AWS account at aws.amazon.com. You will need a credit card for verification, but you will not be charged as long as you stay within free tier limits. Enable billing alerts immediately so you get notified if anything exceeds the free tier.

### Step 2 — Create the S3 bucket

Go to the S3 console and create a bucket called `weather-pipeline-yourname`. Inside it, create the following prefix structure.

```
weather-pipeline-yourname/
├── raw/
│   └── weather/
│       └── year=2026/month=04/day=28/
├── staging/
│   └── weather_clean/
├── intermediate/
│   └── daily_averages/
└── marts/
    ├── weather_daily/
    └── city_rankings/
```

The raw prefix uses Hive-style partitioning by date. This is important because it lets Athena scan only the partitions you need, which reduces query cost and time.

### Step 3 — Write the Lambda extraction function

Create a Lambda function in Python 3.12. The function calls the OpenWeather API for each city, converts the responses to Parquet format, and writes them to S3.

```python
import json
import os
import boto3
import requests
from datetime import datetime, timezone

s3 = boto3.client("s3")
BUCKET = os.environ["S3_BUCKET"]
API_KEY = os.environ["OPENWEATHER_API_KEY"]
BASE_URL = "https://api.openweathermap.org/data/2.5/weather"

CITIES = [
    {"name": "Nairobi", "lat": -1.2921, "lon": 36.8219},
    {"name": "Mombasa", "lat": -4.0435, "lon": 39.6682},
    {"name": "Lagos", "lat": 6.5244, "lon": 3.3792},
    {"name": "London", "lat": 51.5074, "lon": -0.1278},
    {"name": "New York", "lat": 40.7128, "lon": -74.0060},
    {"name": "Tokyo", "lat": 35.6762, "lon": 139.6503},
    {"name": "Sydney", "lat": -33.8688, "lon": 151.2093},
    {"name": "Dubai", "lat": 25.2048, "lon": 55.2708},
]


def lambda_handler(event, context):
    now = datetime.now(timezone.utc)
    records = []

    for city in CITIES:
        params = {
            "lat": city["lat"],
            "lon": city["lon"],
            "appid": API_KEY,
            "units": "metric",
        }
        response = requests.get(BASE_URL, params=params)
        response.raise_for_status()
        data = response.json()

        record = {
            "city_name": city["name"],
            "temperature_c": data["main"]["temp"],
            "feels_like_c": data["main"]["feels_like"],
            "humidity_pct": data["main"]["humidity"],
            "pressure_hpa": data["main"]["pressure"],
            "wind_speed_ms": data["wind"]["speed"],
            "weather_condition": data["weather"][0]["main"],
            "weather_description": data["weather"][0]["description"],
            "ingested_at": now.isoformat(),
        }
        records.append(record)

    # Write as newline-delimited JSON to S3
    key = (
        f"raw/weather/"
        f"year={now.year}/month={now.month:02d}/day={now.day:02d}/"
        f"weather_{now.strftime('%H%M%S')}.json"
    )
    body = "\n".join(json.dumps(r) for r in records)
    s3.put_object(Bucket=BUCKET, Key=key, Body=body)

    return {"statusCode": 200, "records_written": len(records)}
```

Package the function with the requests library using a Lambda layer or a zip deployment. Store your API key in AWS Systems Manager Parameter Store or as a Lambda environment variable.

### Step 4 — Schedule the Lambda with EventBridge

Go to the EventBridge console. Create a new rule with a schedule expression of `rate(1 hour)`. Set the target as your Lambda function. That is the entire orchestration for the extraction step. No Airflow needed.

### Step 5 — Set up Glue Data Catalog

Create a Glue database called `weather_db`. Then create a table for the raw data.

You can do this through the Glue console or with the AWS CLI.

```sql
-- Run this in the Athena query editor
CREATE EXTERNAL TABLE weather_db.weather_raw (
    city_name STRING,
    temperature_c DOUBLE,
    feels_like_c DOUBLE,
    humidity_pct INT,
    pressure_hpa INT,
    wind_speed_ms DOUBLE,
    weather_condition STRING,
    weather_description STRING,
    ingested_at STRING
)
PARTITIONED BY (year INT, month INT, day INT)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://weather-pipeline-yourname/raw/weather/'
```

After data lands in S3, run `MSCK REPAIR TABLE weather_db.weather_raw` in Athena to discover new partitions. Alternatively, add a partition repair step to your Lambda function using boto3's Glue client.

### Step 6 — Set up dbt with Athena

Install dbt with the Athena adapter.

```bash
pip install dbt-athena-community
```

Configure `profiles.yml` to connect to Athena.

```yaml
weather_pipeline:
  target: dev
  outputs:
    dev:
      type: athena
      s3_staging_dir: s3://weather-pipeline-yourname/dbt-staging/
      s3_data_dir: s3://weather-pipeline-yourname/
      region_name: us-east-1
      database: weather_db
      schema: analytics
      work_group: primary
```

Write the staging model. This cleans the raw data and outputs Parquet.

```sql
-- models/staging/stg_weather_raw.sql
{{ config(materialized='table', format='parquet') }}

select
    city_name,
    temperature_c,
    feels_like_c,
    humidity_pct,
    pressure_hpa,
    wind_speed_ms,
    weather_condition,
    weather_description,
    cast(ingested_at as timestamp) as ingested_at,
    cast(cast(ingested_at as timestamp) as date) as observation_date,
    hour(cast(ingested_at as timestamp)) as observation_hour
from {{ source('weather_db', 'weather_raw') }}
where temperature_c is not null
```

Write the intermediate model for daily averages.

```sql
-- models/intermediate/int_daily_averages.sql
{{ config(materialized='table', format='parquet') }}

select
    city_name,
    observation_date,
    avg(temperature_c) as avg_temp_c,
    min(temperature_c) as min_temp_c,
    max(temperature_c) as max_temp_c,
    avg(humidity_pct) as avg_humidity_pct,
    avg(wind_speed_ms) as avg_wind_speed_ms,
    count(*) as observation_count
from {{ ref('stg_weather_raw') }}
group by city_name, observation_date
```

Write the mart model for city rankings.

```sql
-- models/marts/mart_city_rankings.sql
{{ config(materialized='table', format='parquet') }}

select
    city_name,
    observation_date,
    avg_temp_c,
    avg_humidity_pct,
    avg_wind_speed_ms,
    rank() over (
        partition by observation_date order by avg_temp_c desc
    ) as temp_rank_hottest,
    rank() over (
        partition by observation_date order by avg_wind_speed_ms desc
    ) as wind_rank_windiest
from {{ ref('int_daily_averages') }}
```

Add tests the same way as the GCP version. Run everything locally.

```bash
dbt run
dbt test
dbt docs generate
```

When dbt runs against Athena, it creates new tables in S3 as Parquet files and registers them in the Glue Data Catalog automatically. Your staging, intermediate, and mart data all live as clean Parquet files in S3.

### Step 7 — Automate dbt with GitHub Actions

Since dbt runs locally and does not require a running server, you can automate it through GitHub Actions instead of Airflow. This simplifies the stack significantly.

```yaml
# .github/workflows/dbt_daily.yml
name: dbt daily run

on:
  schedule:
    - cron: '0 6 * * *'  # 6 AM UTC daily
  push:
    branches: [main]

jobs:
  dbt-run:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: '3.11'
      - run: pip install dbt-athena-community
      - run: |
          cd dbt_weather
          dbt deps
          dbt run
          dbt test
        env:
          AWS_ACCESS_KEY_ID: ${{ secrets.AWS_ACCESS_KEY_ID }}
          AWS_SECRET_ACCESS_KEY: ${{ secrets.AWS_SECRET_ACCESS_KEY }}
          AWS_DEFAULT_REGION: us-east-1
```

This runs dbt every morning and on every push to main. Store your AWS credentials as GitHub Actions secrets.

### Step 8 — Set up Metabase

Run Metabase locally in Docker.

```bash
docker run -d -p 3000:3000 --name metabase metabase/metabase
```

Go to localhost:3000. During setup, choose Athena as the database. Provide your AWS access key, secret key, region, S3 staging directory, and work group. Metabase will connect to Athena and can query all your Glue catalog tables. Build your dashboards against the mart tables.

### Step 9 — Write the README and ship

Your README should include an architecture diagram showing Lambda, S3, Glue, Athena, dbt, and Metabase. Describe each component, include setup instructions, and add a screenshot of your dashboard. Push everything to GitHub.

---

## AWS vs GCP comparison for this project

Both approaches build the same pipeline and teach the same concepts. The differences are in how the services map.

The GCP version is simpler to set up. BigQuery is a single service that handles storage, compute, and metadata. You load data, query it, and dbt writes to it. Three things in one place.

The AWS version uses more services but teaches you how real AWS data platforms work. S3 for storage. Glue for metadata. Athena for queries. Lambda for compute. EventBridge for scheduling. This separation of concerns is how production AWS data platforms are built at most companies, and understanding it is valuable if you're targeting AWS shops.

The AWS version also avoids running Airflow entirely. Lambda plus EventBridge handles extraction, and GitHub Actions handles dbt. This is a lighter-weight stack that is easier to maintain and costs nothing. If you want the Airflow experience for your resume, you can add it later by running Airflow locally in Docker and having it trigger Lambda and dbt instead of EventBridge and GitHub Actions.

dbt works identically in both. The SQL models, tests, and documentation are the same. Only the adapter and profile configuration change.

If your target companies use AWS, build this version. If they use GCP, build the GCP version. If you have time, build both and write an article comparing the experience. That article alone would be worth more than most portfolio projects.