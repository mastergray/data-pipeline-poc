-- Follow the inserts from the bottom of this file: the Kafka engine feeds
-- ingest_arrivals, then inserts into arrivals trigger store_observations.
-- The clickhouse group tracks its offsets independently of the raw-sink group.
CREATE DATABASE IF NOT EXISTS weather;

-- Store the Kafka identity so a consumer retry cannot inflate the arrival rate.
CREATE TABLE IF NOT EXISTS weather.arrivals (
    kafka_partition UInt32, kafka_offset UInt64, station_id String, event_id String,
    event_time DateTime64(6, 'UTC'), ingested_at DateTime64(6, 'UTC'),
    air_temperature_c Nullable(Float64), precipitation_mm Nullable(Float64)
) ENGINE = ReplacingMergeTree ORDER BY (kafka_partition, kafka_offset);

CREATE TABLE IF NOT EXISTS weather.weather_observations (
    station_id String, event_id String, event_time DateTime64(6, 'UTC'),
    ingested_at DateTime64(6, 'UTC'), air_temperature_c Nullable(Float64),
    precipitation_mm Nullable(Float64),
    -- ReplacingMergeTree keeps the largest version. Prefer the earliest arrival.
    version UInt64 MATERIALIZED bitNot(toUInt64(toUnixTimestamp64Micro(ingested_at)))
) ENGINE = ReplacingMergeTree(version) ORDER BY (station_id, event_time);

CREATE MATERIALIZED VIEW IF NOT EXISTS weather.store_observations TO weather.weather_observations AS
SELECT station_id, event_id, event_time, ingested_at, air_temperature_c, precipitation_mm
FROM weather.arrivals;

-- Background merges may still leave multiple physical rows for a station/time.
-- FINAL applies the table's replacement rule at query time, even during replay.
CREATE VIEW IF NOT EXISTS weather.measurements AS
SELECT station_id, event_id, event_time, ingested_at, air_temperature_c, precipitation_mm
FROM weather.weather_observations FINAL;

CREATE VIEW IF NOT EXISTS weather.rolling_temperature AS
SELECT station_id, event_time, avgOrNull(air_temperature_c) OVER (
    PARTITION BY station_id ORDER BY toUnixTimestamp(event_time)
    RANGE BETWEEN 3599 PRECEDING AND CURRENT ROW
) AS rolling_temperature_c FROM weather.measurements;

CREATE TABLE IF NOT EXISTS weather.temperature_band (
    id UInt8, lower_c Float64, upper_c Float64, CONSTRAINT valid_band CHECK lower_c < upper_c
) ENGINE = MergeTree ORDER BY id;
INSERT INTO weather.temperature_band
SELECT 1, 0., 12. WHERE NOT EXISTS (SELECT 1 FROM weather.temperature_band WHERE id=1);

-- Number the runs in event-time order. An in-band/null reading or a gap starts
-- a new run; summing outside within each run gives the consecutive-slot count.
CREATE VIEW IF NOT EXISTS weather.alert_slots AS
WITH observed AS (
    SELECT station_id, event_time,
           ifNull(air_temperature_c < lower_c OR air_temperature_c > upper_c, false) AS outside,
           lagInFrame(event_time) OVER station AS previous
    FROM weather.measurements CROSS JOIN (SELECT lower_c, upper_c FROM weather.temperature_band WHERE id=1) AS band
    WINDOW station AS (PARTITION BY station_id ORDER BY event_time)
), runs AS (
    SELECT *, sum(NOT outside OR event_time != previous + INTERVAL 5 MINUTE)
              OVER (PARTITION BY station_id ORDER BY event_time) AS run
    FROM observed
)
SELECT station_id, event_time, sum(outside) OVER (
    PARTITION BY station_id, run ORDER BY event_time
) AS outside_streak FROM runs;

CREATE USER IF NOT EXISTS weather_reader IDENTIFIED WITH no_password SETTINGS readonly=1;
ALTER USER weather_reader SETTINGS readonly=1, max_execution_time=30 CHANGEABLE_IN_READONLY;
GRANT SELECT ON weather.* TO weather_reader;

CREATE TABLE IF NOT EXISTS weather.kafka_observations (
    station_id String, event_id String, event_time String, ingested_at String,
    air_temperature_c Nullable(Float64), precipitation_mm Nullable(Float64)
) ENGINE = Kafka SETTINGS kafka_broker_list='kafka:29092', kafka_topic_list='weather.observations.v1',
    kafka_group_name='clickhouse', kafka_format='JSONEachRow', kafka_num_consumers=1,
    kafka_flush_interval_ms=500;

CREATE MATERIALIZED VIEW IF NOT EXISTS weather.ingest_arrivals TO weather.arrivals AS
SELECT _partition AS kafka_partition, _offset AS kafka_offset, station_id, event_id,
       parseDateTime64BestEffort(event_time, 6, 'UTC') AS event_time,
       parseDateTime64BestEffort(ingested_at, 6, 'UTC') AS ingested_at,
       air_temperature_c, precipitation_mm FROM weather.kafka_observations;
