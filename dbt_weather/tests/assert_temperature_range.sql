-- Custom singular test: temperature should always fall in a physically plausible range.
-- Returns rows that fail the assertion. dbt fails the test if any rows are returned.

select *
from {{ ref('stg_weather_raw') }}
where temperature_c < -90 or temperature_c > 60
