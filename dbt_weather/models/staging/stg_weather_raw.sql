-- The Lambda already writes structured records, so staging just casts the
-- timestamp string and derives a couple of helper columns. Athena/Trino syntax.

with source as (
    select
        city_name,
        temperature_c,
        feels_like_c,
        humidity_pct,
        pressure_hpa,
        wind_speed_ms,
        wind_deg,
        cloud_cover_pct,
        weather_condition,
        weather_description,
        ingested_at,
        year,
        month,
        day
    from {{ source('weather_db', 'weather_raw') }}
)

select
    city_name,
    cast(temperature_c as double) as temperature_c,
    cast(feels_like_c as double) as feels_like_c,
    cast(humidity_pct as integer) as humidity_pct,
    cast(pressure_hpa as integer) as pressure_hpa,
    cast(wind_speed_ms as double) as wind_speed_ms,
    cast(wind_deg as integer) as wind_deg,
    cast(cloud_cover_pct as integer) as cloud_cover_pct,
    weather_condition,
    weather_description,
    cast(from_iso8601_timestamp(ingested_at) as timestamp) as ingested_at,
    cast(from_iso8601_timestamp(ingested_at) as date) as observation_date,
    hour(from_iso8601_timestamp(ingested_at)) as observation_hour,
    year as ingest_year,
    month as ingest_month,
    day as ingest_day
from source
where temperature_c is not null
