select
    city_name,
    observation_date,
    avg_temp_c,
    {{ celsius_to_fahrenheit('avg_temp_c') }} as avg_temp_f,
    min_temp_c,
    max_temp_c,
    avg_humidity_pct,
    avg_pressure_hpa,
    avg_wind_speed_ms,
    observation_count
from {{ ref('int_daily_averages') }}
