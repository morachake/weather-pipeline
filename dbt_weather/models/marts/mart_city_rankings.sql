select
    city_name,
    observation_date,
    avg_temp_c,
    avg_humidity_pct,
    avg_wind_speed_ms,
    rank() over (partition by observation_date order by avg_temp_c desc) as temp_rank_hottest,
    rank() over (partition by observation_date order by avg_temp_c asc) as temp_rank_coldest,
    rank() over (partition by observation_date order by avg_humidity_pct desc) as humidity_rank_most_humid,
    rank() over (partition by observation_date order by avg_wind_speed_ms desc) as wind_rank_windiest
from {{ ref('int_daily_averages') }}
