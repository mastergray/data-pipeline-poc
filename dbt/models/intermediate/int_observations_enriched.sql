{# ref() declares dependencies to dbt. The join adds station metadata to each
   reading; its UTC event date is the day the weather was observed. #}
select
    o.*, s.name as station_name, s.latitude, s.longitude, s.network,
    (o.event_time at time zone 'UTC')::date as event_date
from {{ ref('stg_weather_observations') }} o
join {{ ref('stg_stations') }} s using (station_id)
