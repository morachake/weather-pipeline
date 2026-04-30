select
    city_name,
    observation_date,
    avg(temperature_c) as avg_temp_c,
    min(temperature_c) as min_temp_c,
    max(temperature_c) as max_temp_c,
    avg(cast(humidity_pct as double)) as avg_humidity_pct,
    avg(cast(pressure_hpa as double)) as avg_pressure_hpa,
    avg(wind_speed_ms) as avg_wind_speed_ms,
    count(*) as observation_count
from {{ ref('stg_weather_raw') }}
group by city_name, observation_date
