with coverage as (
    select *, count(*) over (partition by station_id, event_date) as rows_per_day,
           greatest(event_date::timestamptz, '{{ var("window_start") }}'::timestamptz) as lo,
           least((event_date + 1)::timestamptz, '{{ var("window_end") }}'::timestamptz) as hi
    from {{ ref('mart_daily_weather') }}
)
select * from coverage
where rows_per_day <> 1 or expected_slots not between 1 and 288
   or expected_slots <> ceil(epoch(hi) / 300) - ceil(epoch(lo) / 300)
   or temperature_observed + temperature_missing <> expected_slots
   or precipitation_observed + precipitation_missing <> expected_slots
