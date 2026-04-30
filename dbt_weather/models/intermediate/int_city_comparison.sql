with daily as (
    select * from {{ ref('int_daily_averages') }}
),

city_overall as (
    select
        city_name,
        avg(avg_temp_c) as overall_avg_temp_c,
        avg(avg_humidity_pct) as overall_avg_humidity_pct,
        avg(avg_wind_speed_ms) as overall_avg_wind_speed_ms,
        min(min_temp_c) as overall_min_temp_c,
        max(max_temp_c) as overall_max_temp_c,
        sum(observation_count) as total_observations
    from daily
    group by city_name
)

select
    daily.city_name,
    daily.observation_date,
    daily.avg_temp_c,
    daily.avg_humidity_pct,
    daily.avg_wind_speed_ms,
    city_overall.overall_avg_temp_c,
    daily.avg_temp_c - city_overall.overall_avg_temp_c as temp_diff_from_city_avg_c,
    city_overall.overall_avg_humidity_pct,
    city_overall.overall_avg_wind_speed_ms,
    city_overall.total_observations
from daily
left join city_overall
    on daily.city_name = city_overall.city_name
