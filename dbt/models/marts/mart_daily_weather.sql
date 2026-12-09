{# Start from every expected station/slot pair in the half-open replay window.
   The left join keeps a slot even if its reading never arrived. COUNT(column)
   skips nulls but includes a measured 0, so a dry day and missing rain data
   produce different coverage counts and totals. #}
with bounds as (
    select '{{ var("window_start") }}'::timestamptz as starts_at,
           '{{ var("window_end") }}'::timestamptz as ends_at
), slots as (
    select t.slot, (t.slot at time zone 'UTC')::date as event_date
    from bounds,
    lateral generate_series(time_bucket(interval '5 minutes', starts_at), ends_at,
                            interval '5 minutes') as t(slot)
    where t.slot >= starts_at and t.slot < ends_at
)
select
    s.station_id, s.name as station_name, slots.event_date,
    count(*) as expected_slots,
    count(o.air_temperature_c) as temperature_observed,
    count(*) - count(o.air_temperature_c) as temperature_missing,
    count(o.precipitation_mm) as precipitation_observed,
    count(*) - count(o.precipitation_mm) as precipitation_missing,
    avg(o.air_temperature_c order by slots.slot) as mean_temperature_c,
    min(o.air_temperature_c) as min_temperature_c,
    max(o.air_temperature_c) as max_temperature_c,
    sum(o.precipitation_mm order by slots.slot) as total_precipitation_mm
from {{ ref('stg_stations') }} s
cross join slots
left join {{ ref('int_observations_enriched') }} o
    on s.station_id = o.station_id and slots.slot = o.event_time
group by s.station_id, s.name, slots.event_date
