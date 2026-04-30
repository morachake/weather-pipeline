-- Run these statements in the Athena query editor (or via `aws athena start-query-execution`).
-- Replace `weather-pipeline-yourname` with the bucket created in step 2 of the README.

-- 1. Glue database that holds all weather tables (raw + dbt outputs).
CREATE DATABASE IF NOT EXISTS weather_db
COMMENT 'Weather analytics pipeline (raw + dbt staging/intermediate/marts)'
LOCATION 's3://weather-pipeline-yourname/';

-- 2. External table over the raw newline-delimited JSON written by the Lambda.
--    Hive-style partitioning on year/month/day keeps Athena scans cheap.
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
WITH SERDEPROPERTIES (
    'ignore.malformed.json' = 'true'
)
LOCATION 's3://weather-pipeline-yourname/raw/weather/'
TBLPROPERTIES (
    'classification' = 'json',
    'projection.enabled' = 'true',
    'projection.year.type' = 'integer',
    'projection.year.range' = '2026,2035',
    'projection.month.type' = 'integer',
    'projection.month.range' = '1,12',
    'projection.month.digits' = '2',
    'projection.day.type' = 'integer',
    'projection.day.range' = '1,31',
    'projection.day.digits' = '2',
    'storage.location.template' = 's3://weather-pipeline-yourname/raw/weather/year=${year}/month=${month}/day=${day}/'
);

-- Partition projection (above) means you do NOT need to run MSCK REPAIR TABLE
-- and the Lambda can skip its glue.create_partition call. Keep both options
-- enabled and the Lambda's create_partition will be a harmless no-op.

-- 3. Quick smoke test:
-- SELECT COUNT(*) FROM weather_db.weather_raw WHERE year = 2026;
