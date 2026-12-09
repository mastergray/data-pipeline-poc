{% set path = 's3://lake/raw/weather_observations/event_date=*/*.parquet' %}
{% set files = run_query("select file from glob('" ~ path ~ "') limit 1") %}
{% if execute and files.rows | length %}
select
    station_id::varchar as station_id,
    event_id::varchar as event_id,
    event_time::timestamptz as event_time,
    ingested_at::timestamptz as ingested_at,
    air_temperature_c::double as air_temperature_c,
    precipitation_mm::double as precipitation_mm
from read_parquet('{{ path }}', union_by_name=true)
{# One raw row represents one Kafka arrival. Rank copies of each event so a
   resend cannot add its precipitation to the daily total a second time. #}
qualify row_number() over (
    partition by event_id
    order by ingested_at::timestamptz, kafka_partition, kafka_offset
) = 1
{% else %}
select null::varchar as station_id, null::varchar as event_id,
       null::timestamptz as event_time, null::timestamptz as ingested_at,
       null::double as air_temperature_c, null::double as precipitation_mm
where false
{% endif %}
