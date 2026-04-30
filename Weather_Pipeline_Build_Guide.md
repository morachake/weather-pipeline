# Real-Time Weather Analytics Pipeline — Complete Build Guide

## The free stack

Every tool in this project has a free tier that is more than sufficient for building and running the entire pipeline. You will not need to spend any money.

**OpenWeather API** is the data source. The free tier gives you 60 API calls per minute and 1,000,000 calls per month. You only need to sign up with an email address. No credit card required. The API returns current weather, forecasts, and historical data in JSON format. You will use the Current Weather endpoint, which returns temperature, humidity, wind speed, pressure, and weather descriptions for any coordinates on earth. Sign up at openweathermap.org and your API key will be active within a few hours.

**Google BigQuery Sandbox** is the data warehouse. No credit card required. You get 10 GB of active storage and 1 TB of processed query data per month. Tables expire after 60 days, but for a learning project that is not a problem. BigQuery also gives you access to dozens of public datasets, including NOAA weather data that you can use for historical analysis alongside the data you ingest from OpenWeather. Sign up at console.cloud.google.com/bigquery with a regular Google account.

**dbt Core** is the transformation layer. dbt Core is open source and completely free. You install it with pip and run it from the command line. It connects to BigQuery using a service account key. dbt Cloud has a free developer tier as well if you prefer a web interface, but dbt Core is all you need.

**Apache Airflow** runs locally in Docker. You will use the official Airflow Docker Compose setup. It runs the webserver, scheduler, and a worker on your machine. Completely free. The only requirement is that you have Docker installed.

**Metabase** is the dashboard tool. Metabase is open source. You can run it locally in Docker alongside Airflow. It connects to BigQuery and lets you build charts and dashboards without writing any frontend code.

**Docker and Docker Compose** run everything locally. Free and open source. You will containerise Airflow, Metabase, and your Python extraction scripts.

**GitHub** hosts your code and runs CI/CD through GitHub Actions. The free tier gives you 2,000 minutes of Actions per month, which is more than enough for running dbt tests and linting on every push.

**DuckDB** is an optional local alternative to BigQuery if you want to develop offline. It is a free, embedded analytical database that works like a local data warehouse. You can develop and test your dbt models locally against DuckDB, then deploy to BigQuery.

Total cost of this entire stack is zero.

---

## Architecture

The pipeline follows a standard ELT pattern. Data moves through five stages.

**Extract.** A Python script calls the OpenWeather API for a list of cities. It receives JSON responses containing current weather conditions. The script runs inside an Airflow DAG on an hourly schedule.

**Load.** The Python script writes the raw JSON responses to a staging table in BigQuery. Each record includes the raw payload, the city name, and an ingestion timestamp. Nothing is transformed at this point. The data lands in BigQuery exactly as the API returned it.

**Transform.** dbt models read from the raw staging table and transform the data into clean, analytical tables. The staging model parses the JSON, extracts individual fields, casts data types, and handles nulls. Intermediate models compute daily averages, city comparisons, and trend calculations. Mart models serve the final tables that Metabase queries.

**Orchestrate.** Airflow coordinates the entire flow. One DAG runs hourly to extract and load weather data. A second DAG runs daily to execute dbt transformations. Dependencies ensure that dbt does not run until the extraction tasks have completed.

**Serve.** Metabase connects to BigQuery and reads from the mart tables. Dashboards display daily temperature trends, humidity comparisons across cities, wind patterns, and weather condition distributions.

---

## Step-by-step build

### Step 1 — Set up the project structure

Create a project directory with the following layout. This is the structure you will push to GitHub.

```
weather-pipeline/
├── dags/
│   ├── extract_weather.py
│   └── run_dbt.py
├── extract/
│   ├── weather_api.py
│   └── cities.json
├── dbt_weather/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/
│   │   │   └── stg_weather_raw.sql
│   │   ├── intermediate/
│   │   │   ├── int_daily_averages.sql
│   │   │   └── int_city_comparison.sql
│   │   └── marts/
│   │       ├── mart_weather_daily.sql
│   │       └── mart_city_rankings.sql
│   ├── tests/
│   │   └── assert_temperature_range.sql
│   └── macros/
│       └── celsius_to_fahrenheit.sql
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── .github/
│   └── workflows/
│       └── dbt_ci.yml
└── README.md
```

### Step 2 — Get your API key

Go to openweathermap.org and sign up with your email. Your API key will appear in your account dashboard. It may take up to 2 hours to activate. Store the key as an environment variable. Never commit it to Git.

```bash
export OPENWEATHER_API_KEY="your_key_here"
```

### Step 3 — Write the extraction script

Create a Python script that calls the OpenWeather API for a list of cities. Start with 5 to 10 cities to keep within comfortable rate limits.

```python
# extract/weather_api.py
import requests
import json
from datetime import datetime, timezone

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

def fetch_weather(city):
    params = {
        "lat": city["lat"],
        "lon": city["lon"],
        "appid": API_KEY,
        "units": "metric"
    }
    response = requests.get(BASE_URL, params=params)
    response.raise_for_status()
    data = response.json()
    return {
        "city_name": city["name"],
        "raw_json": json.dumps(data),
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }

def extract_all():
    records = []
    for city in CITIES:
        record = fetch_weather(city)
        records.append(record)
    return records
```

### Step 4 — Set up BigQuery

Go to console.cloud.google.com/bigquery. Create a new project called `weather-pipeline`. Inside it, create a dataset called `raw_weather`. Then create a table called `weather_raw` with three columns.

```sql
CREATE TABLE raw_weather.weather_raw (
    city_name STRING,
    raw_json STRING,
    ingested_at TIMESTAMP
);
```

To load data from Python, install the BigQuery client library and use a service account key for authentication.

```bash
pip install google-cloud-bigquery
```

Add a load function to your extraction script that inserts rows into the `weather_raw` table after each extraction run.

```python
from google.cloud import bigquery

def load_to_bigquery(records):
    client = bigquery.Client(project="weather-pipeline")
    table_id = "weather-pipeline.raw_weather.weather_raw"
    errors = client.insert_rows_json(table_id, records)
    if errors:
        raise RuntimeError(f"BigQuery insert errors: {errors}")
```

### Step 5 — Set up dbt

Install dbt with the BigQuery adapter.

```bash
pip install dbt-bigquery
```

Initialise the project.

```bash
dbt init dbt_weather
```

Configure `profiles.yml` to connect to your BigQuery project using a service account JSON key.

Write your first staging model. This parses the raw JSON column into individual fields.

```sql
-- models/staging/stg_weather_raw.sql
with source as (
    select
        city_name,
        json_extract_scalar(raw_json, '$.main.temp') as temperature_c,
        json_extract_scalar(raw_json, '$.main.humidity') as humidity_pct,
        json_extract_scalar(raw_json, '$.main.pressure') as pressure_hpa,
        json_extract_scalar(raw_json, '$.wind.speed') as wind_speed_ms,
        json_extract_scalar(raw_json, '$.weather[0].main') as weather_condition,
        json_extract_scalar(raw_json, '$.weather[0].description') as weather_description,
        ingested_at
    from {{ source('raw_weather', 'weather_raw') }}
)

select
    city_name,
    cast(temperature_c as float64) as temperature_c,
    cast(humidity_pct as int64) as humidity_pct,
    cast(pressure_hpa as int64) as pressure_hpa,
    cast(wind_speed_ms as float64) as wind_speed_ms,
    weather_condition,
    weather_description,
    ingested_at,
    date(ingested_at) as observation_date,
    extract(hour from ingested_at) as observation_hour
from source
where temperature_c is not null
```

Write an intermediate model for daily averages.

```sql
-- models/intermediate/int_daily_averages.sql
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

Write a mart model for city rankings.

```sql
-- models/marts/mart_city_rankings.sql
select
    city_name,
    observation_date,
    avg_temp_c,
    avg_humidity_pct,
    avg_wind_speed_ms,
    rank() over (partition by observation_date order by avg_temp_c desc) as temp_rank_hottest,
    rank() over (partition by observation_date order by avg_wind_speed_ms desc) as wind_rank_windiest
from {{ ref('int_daily_averages') }}
```

Add dbt tests. Create a schema YAML file that tests for not null, unique combinations, and accepted value ranges.

```yaml
# models/staging/schema.yml
version: 2
models:
  - name: stg_weather_raw
    columns:
      - name: city_name
        tests:
          - not_null
      - name: temperature_c
        tests:
          - not_null
      - name: humidity_pct
        tests:
          - not_null
```

Write a custom singular test that checks temperature values fall within a reasonable range.

```sql
-- tests/assert_temperature_range.sql
select *
from {{ ref('stg_weather_raw') }}
where temperature_c < -90 or temperature_c > 60
```

Run everything locally to confirm it works.

```bash
cd dbt_weather
dbt run
dbt test
dbt docs generate
dbt docs serve
```

### Step 6 — Set up Airflow with Docker

Use the official Airflow Docker Compose file. Download it from the Airflow documentation.

```bash
curl -LfO 'https://airflow.apache.org/docs/apache-airflow/stable/docker-compose.yaml'
```

Create a `.env` file with your environment variables.

```
OPENWEATHER_API_KEY=your_key_here
GOOGLE_APPLICATION_CREDENTIALS=/opt/airflow/keys/service-account.json
```

Write the extraction DAG.

```python
# dags/extract_weather.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from extract.weather_api import extract_all, load_to_bigquery

default_args = {
    "owner": "jacob",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="extract_weather",
    default_args=default_args,
    schedule_interval="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["weather", "extraction"],
) as dag:

    def run_extraction():
        records = extract_all()
        load_to_bigquery(records)

    extract_task = PythonOperator(
        task_id="extract_and_load_weather",
        python_callable=run_extraction,
    )
```

Write the dbt DAG.

```python
# dags/run_dbt.py
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "jacob",
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="run_dbt_transforms",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["weather", "dbt"],
) as dag:

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/dbt_weather && dbt run",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/dbt_weather && dbt test",
    )

    dbt_run >> dbt_test
```

Start Airflow.

```bash
docker compose up -d
```

The Airflow web UI will be available at localhost:8080. Default credentials are airflow/airflow. You should see both DAGs in the interface. Enable them and watch the first runs complete.

### Step 7 — Set up Metabase

Add Metabase to your Docker Compose file.

```yaml
metabase:
  image: metabase/metabase:latest
  ports:
    - "3000:3000"
  environment:
    MB_DB_TYPE: h2
```

Start it with `docker compose up -d metabase`. Go to localhost:3000 and follow the setup wizard. Connect it to BigQuery using your service account key. Point it at your mart tables.

Build dashboards showing daily temperature trends per city, a humidity comparison bar chart, a wind speed ranking table, and a weather condition distribution pie chart. Metabase makes this straightforward without writing any code.

### Step 8 — Add CI/CD with GitHub Actions

Create a workflow file that runs dbt tests on every push and pull request.

```yaml
# .github/workflows/dbt_ci.yml
name: dbt CI

on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

jobs:
  dbt-test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: '3.11'
      - run: pip install dbt-bigquery
      - run: |
          cd dbt_weather
          dbt deps
          dbt compile
          dbt test
        env:
          GOOGLE_APPLICATION_CREDENTIALS: ${{ secrets.GCP_SA_KEY }}
```

Store your BigQuery service account key as a GitHub Actions secret.

### Step 9 — Write the README

Your README should include an architecture diagram, a description of each component, setup instructions, and a section explaining the data model. This is the first thing a hiring manager or recruiter will see when they visit your repo. Make it clear, concise, and professional. Include a screenshot of your Metabase dashboard.

---

## What you will learn by building this

This single project touches every major tool in the modern data engineering stack. By the time you finish it, you will have practical experience with Python for data extraction, BigQuery as a cloud data warehouse, dbt for SQL-based transformations with testing and documentation, Airflow for pipeline orchestration, Docker for containerisation, Metabase for data visualisation, and GitHub Actions for CI/CD.

More importantly, you will have a working, end-to-end pipeline that you can point to in job interviews and on your resume. It demonstrates that you can design a data architecture, implement each layer, handle errors, test data quality, and deliver a usable product to end users.

The project is extensible. Once the base pipeline works, you can add more cities, pull forecast data in addition to current weather, implement incremental loading in dbt, add Slack alerts on pipeline failure, or connect a second data source to practice multi-source integration.

Start with the extraction script and BigQuery. Get data flowing first. Then add dbt. Then add Airflow. Then add Metabase. Then add CI/CD. Build one layer at a time and verify each one works before adding the next. This is how production systems are built, and it is the approach that will teach you the most.
