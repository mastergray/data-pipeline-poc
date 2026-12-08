select station_id, event_time
from {{ ref('stg_weather_observations') }}
group by station_id, event_time
having count(*) <> 1
    or min(precipitation_mm) < 0
    or event_time <> time_bucket(interval '5 minutes', event_time)
