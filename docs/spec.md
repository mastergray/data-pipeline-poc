# Weather pipeline POC: project spec

A local proof of concept that runs a batch ELT pipeline and a real-time pipeline side by side on one dataset, using the tools a production team would use.

Milestones 1–6 passed the combined ten-test suite. The daily report matched all 288 NOAA source readings for December 17, 2006 and rebuilt identically from raw data. Milestone 6 adds the live dashboard and temperature alert. All 14 Milestone 7 failure drills have been verified against isolated Compose stacks. The [drill record](failure-drills.md) documents predictions, observed results and recovery checks.

Milestone 8 adds one local dashboard for controlling NOAA replay, viewing observation times in the browser’s time zone and accessing pipeline services.

## 1. Goals

- Learn the standard data engineering stack by building it: Kafka, Airflow, dbt, object storage, a real-time store.
- See one stream of events serve both a batch path (daily marts) and a real-time path (live dashboard).
- Practice the properties that matter in production: immutable raw data, idempotent jobs, data tests, replay and backfill.

### Out of scope for the POC

- Authentication, identity provider integration and role-based access.
- Staging and UAT environments, CI/CD (listed under stretch goals).
- Kubernetes. Docker Compose is the runtime.
- High availability. Every service runs as a single instance.

## 2. Architecture

[Pipeline and subsystem diagrams](pipeline-diagrams.md) cover replay, delivery, recovery, batch reporting and live monitoring.

```mermaid
flowchart TD
    sensor[Mock sensor<br/>replays NOAA weather observations] --> gateway[Gateway<br/>FastAPI producer]
    gateway --> kafka[(Kafka topic<br/>weather.observations.v1)]
    kafka --> sink[Raw sink<br/>Python consumer]
    kafka --> ch[(ClickHouse<br/>real-time store)]
    sink --> raw[(MinIO<br/>raw Parquet)]
    postgres[(PostgreSQL<br/>station metadata)] --> ingest[Batch ingest<br/>Airflow DAG, daily]
    ingest --> raw
    raw --> dbt[Transform<br/>Airflow runs dbt on DuckDB]
    dbt --> marts[(Marts<br/>daily weather summaries)]
    ch --> grafana[Grafana<br/>live dashboard]
```

Two paths share the Kafka topic:

- **Real-time path:** always-on services. Mock sensor → gateway → Kafka → ClickHouse → Grafana. No scheduler.
- **Batch path:** scheduled jobs. Kafka → raw sink → MinIO, plus PostgreSQL → MinIO, then dbt builds marts. Airflow schedules the PostgreSQL load and the dbt run.

## 3. Weather observations

Use the NOAA U.S. Climate Reference Network five-minute observations from Champaign 9 SW, Illinois. Keep the annual station file locally in `data/` and record its checksum for reproducible replays. [2006 station file](https://www.ncei.noaa.gov/pub/data/uscrn/products/subhourly01/2006/CRNS0101-05-2006-IL_Champaign_9_SW.txt) · [NOAA field definitions](https://www.ncei.noaa.gov/pub/data/uscrn/products/subhourly01/README.txt)

Read whitespace-separated records. Use WBANNO as the station ID (string), UTC_DATE and UTC_TIME as event time, AIR_TEMPERATURE in °C and PRECIPITATION in mm. Translate documented missing values to null independently for each field. Retain measured zeros.

## 4. Simulated time and wall-clock time

The replayer sends historical observations at a configurable pace, so two clocks are in play:

- **Event time:** the original timestamp from the dataset (2006). All analytics group by this.
- **Ingestion time:** the wall-clock moment the gateway received the event.

Consequences for the design:

- Raw files are partitioned by **event date**, so transforms can work a day at a time.
- Airflow runs on the wall clock. The transform DAG runs hourly and rebuilds from whatever raw data exists. It is not tied to a simulated "today".
- Treat dataset timestamps as UTC for the POC. The replay controller also displays observation times in the browser’s local zone.

## 5. Services

All services run in one Docker Compose project on a shared network. Configuration comes from a `.env` file.

| Service | Image or build | Purpose | Host port |
|---|---|---|---|
| `kafka` | `apache/kafka` (KRaft, single node) | Event log | 9092 |
| `kafka-ui` | Redpanda Console | Browse topics and consumer lag | 8081 |
| `gateway` | build `./gateway` | HTTP ingest, produces to Kafka | 8000 |
| `mock-sensor` | build `./mock_sensor` | Replays the dataset to the gateway | none |
| `dashboard` | build `./dashboard` | Service directory, embedded views and replay controls | 8180 (overridable via `DASHBOARD_PORT`) |
| `raw-sink` | build `./raw_sink` | Consumes the topic, writes Parquet | none |
| `minio` | build `./minio` | S3-compatible object storage | 9000, 9001 |
| `postgres` | `postgres` | Reference data source | 5432 |
| `airflow` | build `./airflow` | Standalone scheduler and UI for daily reference snapshots | 8080 (overridable via `AIRFLOW_UI_PORT`) |
| `clickhouse` | `clickhouse/clickhouse-server` | Real-time store | 8123 |
| `grafana` | `grafana/grafana` | Live dashboard | 3000 |

Notes:

- ClickHouse's native port defaults to 9000, which clashes with MinIO. Bind its HTTP port to loopback. The host ports for ClickHouse and Grafana can be overridden with `CLICKHOUSE_HTTP_PORT` and `GRAFANA_PORT`.
- Run Airflow in standalone mode for the POC. A production deployment splits it into separate components.
- Allow about 8 GB of memory for Docker with everything running. Milestones 1 to 3 need much less.

### Local disk and memory budget

The default week contains 2,016 scheduled five-minute observations. At an illustrative 300 bytes per event, a single pass produces about 0.6 MB of JSON before overhead. The full annual source download is about 14.2 MB. Budget roughly 15 GB for a weekly demo and 8 GB RAM for Docker. Allow 8–15 GB for images and build cache and 2–5 GB for service state, logs and working space, plus data volumes. These are unmeasured allowances. Replays append Kafka records and current raw objects.

Record free space on the Docker storage filesystem before building, after startup, during the first hourly rebuild near the end of replay, and after a consumer reset. Use the largest drop as the observed peak and account separately for the source file if it lives on a different filesystem. Use `docker system df -v` to attribute usage to images, volumes and build cache.

## 6. Repository layout

```
weather-pipeline-poc/
├── docker-compose.yml
├── .env.example
├── README.md
├── data/                      # dataset goes here, git-ignored
├── mock_sensor/
│   ├── Dockerfile
│   └── replay.py
├── gateway/
│   ├── Dockerfile
│   └── app.py
├── raw_sink/
│   ├── Dockerfile
│   └── sink.py
├── postgres/
│   └── init/01_reference_data.sql
├── airflow/
│   ├── Dockerfile
│   └── dags/
│       ├── ingest_reference_data.py
│       └── transform_weather.py
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   └── models/
│       ├── staging/
│       ├── intermediate/
│       └── marts/
├── clickhouse/
│   └── init/01_tables.sql
└── grafana/
    └── provisioning/
```

## 7. Event contract

Topic `weather.observations.v1`, JSON values, key = `station_id`.

```json
{
  "event_id": "sha256 of station_id + event_time",
  "station_id": "example-station",
  "event_time": "2006-12-16T17:25:00Z",
  "ingested_at": "2026-12-06T19:41:07.123Z",
  "air_temperature_c": -1.2,
  "precipitation_mm": 0.0
}
```

Rules:

- `event_id`, `station_id` and `event_time` are required. All measurement fields are nullable, because the dataset has gaps.
- `event_id` is deterministic, so a resent reading has the same ID and can be deduplicated downstream.
- `ingested_at` is set by the gateway, never by the sensor.
- A breaking change to this shape means a new topic, `weather.observations.v2`.

## 8. Component specs

### 8.1 Mock sensor (`mock_sensor/replay.py`)

- Reads the dataset in timestamp order and POSTs one JSON reading per row to `GATEWAY_URL/readings`.
- Converts source missing-value sentinels to `null`. Does not drop rows with missing values.
- Settings from environment variables:
  - `ROWS_PER_SECOND` is a positive target rate and accepts fractions. The default of 60 sends five hours of readings per wall-clock second when downstream services keep up. A value of 0.2 sends one reading every five seconds.
  - Default to 2006-12-17 00:00 UTC inclusive through 2006-12-24 00:00 UTC exclusive (December 17–23). Allow an explicit replay through end of file.
  - `START_DATE` (inclusive) and `END_DATE` (exclusive) accept UTC dates or timestamps to select an event window. A date alone means midnight UTC.
  - `DUPLICATE_RATE` (default 0.005): chance of sending a row twice
  - `LATE_RATE` (default 0.005): chance of holding a row back and sending it 30 to 300 rows later
- A normal restart resumes from a saved position on a volume. An explicit fresh replay of a selected window starts at its first reading with a separate checkpoint, preserving normal replay progress. Set both fault-injection rates to zero to reproduce the same input sequence at different speeds.
- Pacing controls sensor delivery. Preserve source timestamps and event IDs at every speed. Kafka consumers, raw flush timers and Airflow schedules continue on wall time. For an immediate batch comparison, wait for the final raw flush and trigger the transform DAG after reference snapshots exist.
- Mark a reading delivered only after HTTP 202. Keep the checkpoint at the first unconfirmed source row, including any held for late delivery. On a connection failure, timeout or HTTP 503, retry the same reading with backoff and preserve its station ID and event time.
- On HTTP 422, pause the replay and log the source file, row number and validation error. Keep the rejected row pending and stop sending further readings. After the input is corrected, an explicit resume retries that row through the gateway. Advance the checkpoint only across rows confirmed delivered.

#### Live replay controls

Provide local controls to start paused, pause during playback, step and resume the running sensor. Pause takes effect between sends. Report the paused state once any in-flight send settles. While paused, a step sends one pending reading through the normal gateway acknowledgement path and stays paused. Serialize control requests so two sends cannot overlap. A failed step keeps the reading pending and reports the error. Resume continues from the current position at the previous rate or a new positive `ROWS_PER_SECOND`. Pausing or changing pace preserves event timestamps, checkpoint progress and downstream wall-clock schedules.

Expose these commands through a project-local CLI, `./scripts/replayctl`, targeting the sensor in the active Compose project.

| Command | Behavior |
|---|---|
| `./scripts/replayctl pause` | Wait for the in-flight send to settle and report the paused state. |
| `./scripts/replayctl step` | While paused, send one reading and report its event time and delivery result. |
| `./scripts/replayctl resume --rate 5` | Continue at five source readings per second. Omit `--rate` to reuse the previous speed. |
| `./scripts/replayctl status` | Show playback state, configured readings per second and the next pending event timestamp in UTC. At end of input, report completion. |

#### Choosing the starting state for a replay

For a deduplication drill, replay into the existing stack. Each sensor pass gets new Kafka offsets and adds current raw Parquet files in MinIO. Those files persist across runs because the seven-day lifecycle rule applies only to superseded versions. Slower delivery can produce more small files when the 30-second flush timer fires. Faster delivery can briefly increase consumer lag.

For a first-arrival demonstration, use a fresh Compose project with its own empty data volumes and sensor checkpoint. Start it after stopping the normal stack to free the host ports. Use the same source window and reference data for each comparison. This lets you watch an alert develop reading by reading while preserving the normal project's history.

### 8.2 Gateway (`gateway/app.py`)

- FastAPI service.
- `POST /readings`: validates the body with a Pydantic model, computes `event_id`, stamps `ingested_at`, produces to Kafka keyed by `station_id`, and returns 202 only after the broker acknowledges that record. Return 503 if delivery fails or the acknowledgement deadline expires. A timeout can leave the write outcome unknown.
- Invalid bodies return 422 and are not produced.
- `GET /health`: returns 200 when the producer can reach the broker.
- Producer settings: idempotence on, `acks=all`.
- Flushes the producer on shutdown.

### 8.3 Kafka

- Single broker in KRaft mode.
- Topic `weather.observations.v1`: 3 partitions, replication factor 1. Set `retention.ms=604800000` and `message.timestamp.type=LogAppendTime` so the seven-day retention window starts at broker ingestion. Kafka removes eligible log segments during cleanup. The historical `event_time` in the JSON remains the clock for analytics.
- With one station ID, all events land in one partition. The other two exist so the stretch goal of adding more stations needs no topic change.
- Create the topic explicitly at startup. Turn automatic topic creation off.

### 8.4 Raw sink (`raw_sink/sink.py`)

- Consumer group `raw-sink`, manual commits. On first use, explicitly assign each partition at its earliest available offset. For an established checkpoint, fail on missing offsets so recovery can report the unavailable range.
- Buffers messages and flushes when it has 5,000 messages or 30 seconds have passed, whichever is first.
- Before writing any Parquet files, the sink uses a SQLite transaction on the `raw-sink-state` volume to record each participating partition’s start offset and exclusive end offset. Keeps these boundaries for offset resets. On flush, groups records by partition and event date and writes one Parquet file per group:

```
s3://lake/raw/weather_observations/event_date=YYYY-MM-DD/p{partition}-o{first_offset}.parquet
```

- Adds `kafka_partition` and `kafka_offset` columns to every row.
- Commits offsets only after every file in the flush has been written. Delivery is at-least-once.
- On restart or offset reset, use the saved boundaries for previously recorded batches. Reread those exact ranges from Kafka and write the same object keys. Apply the timer and size limits only to new batches. If a required range has expired from Kafka, report the missing range and stop before committing past it.
- Writes values as received. No cleaning or deduplication happens in the raw layer.

### 8.5 MinIO

- One bucket, `lake`, created at startup.
- Prefixes: `raw/weather_observations/`, `raw/reference/`, `marts/`.
- Enable versioning on the lake bucket and configure its lifecycle rule at startup. Each superseded object version becomes eligible for expiration seven days after it becomes noncurrent. Keep current versions indefinitely.

### 8.6 PostgreSQL reference data

Seed the stations table with the station ID from the NOAA file, display name, coordinates and network. The batch enrichment joins each observation to one station.

### 8.7 Airflow DAGs

Retain all task attempt logs for seven days after their DAG run finishes, including failed runs. Clean up eligible logs daily and preserve logs for active runs.

**`ingest_reference_data`**, daily.

- For each reference table, reads the full table from PostgreSQL and writes one Parquet snapshot:

```
s3://lake/raw/reference/{table}/snapshot_date=YYYY-MM-DD/{table}.parquet
```

- Overwrites the file for its run date, so reruns are idempotent.
- Emits the `s3://lake/raw/reference/stations` asset on each successful publication, with the dated object key and row count in the event metadata.
- Retries 3 times.

**`transform_weather`**, hourly, and also triggered when the reference assets update.

- One task: `dbt build`, which runs models and their tests.
- A failing test fails the task.
- Starts as a full rebuild. Incremental models are a stretch goal.

### 8.8 dbt models (dbt-duckdb)

DuckDB reads Parquet from MinIO through its S3 support. Airflow builds a temporary database on its volume. After all dbt tests pass, it publishes the Parquet export and replaces the local copy at `/opt/airflow/weather.duckdb`.

| Layer | Model | What it does |
|---|---|---|
| Staging | `stg_weather_observations` | Reads raw Parquet, casts types, deduplicates on `event_id` keeping the earliest `ingested_at` |
| Staging | `stg_stations` | Reads the latest station snapshot |
| Intermediate | `int_observations_enriched` | Joins station metadata and derives UTC observation date |
| Mart | `mart_daily_weather` | Daily mean, minimum and maximum air temperature and total precipitation per station |

For each variable report observed and missing five-minute slots within the selected replay window. An all-missing day's statistic is null. A valid zero counts as observed. Test unique event IDs, one row per station and day, exactly one station match, nonnegative precipitation and observed plus missing equal to expected slots (288 per full UTC day).

The daily report is available as `s3://lake/marts/mart_daily_weather.parquet`. Each successful full rebuild replaces that object.

### 8.9 ClickHouse

Created by `clickhouse/init/01_tables.sql`:

- A Kafka engine table reading `weather.observations.v1` as `JSONEachRow`, consumer group `clickhouse`.
- A `ReplacingMergeTree` table `weather_observations`, ordered by `(station_id, event_time)`, so duplicates collapse.
- Two materialized views carry Kafka records through `weather.arrivals` into `weather_observations`. The arrival table identifies each record by partition and offset.
- A view over `weather_observations FINAL` returns one reading per station and event time even before background merges. Use it for all measurement panels, temperature alerts and daily weather comparisons. Calculate the rolling one-hour average over this view on event time.
- Count ingestion throughput separately at arrival time so the events-per-second panel includes resends.

### 8.10 Grafana

Provisioned from files, so the dashboard exists on first start.

- Data source: ClickHouse.
- Panels: latest air temperature, rolling one-hour mean temperature, precipitation by observation time, events ingested per second.
- The configurable band is 0 through 12 °C inclusive. The default week has five distinct episodes outside this band across 2,016 readings. The README records the alternative bands and their episode counts.
- Evaluate the alert per station in event-time order. An episode starts on the sixth consecutive five-minute slot with temperature outside the band. An in-band reading, null temperature or missing slot breaks the streak.
- The two historical charts end at the latest event time for station 54808. The throughput chart covers the last wall-clock hour. Grafana refreshes the panels every five seconds and evaluates the alert every ten seconds.

### 8.11 Pipeline dashboard and replay controls

Serve one loopback-accessible dashboard for the active Compose project. Include the replay controller as a destination in all dashboard modes. The page and CLI share the sensor’s replay state, serialized delivery loop and durable checkpoints. Refreshing the page shows the current state. Playback continues if the browser closes.

| Control | Behavior |
|---|---|
| Start new replay | From a stopped or completed run, start the selected NOAA window at its first reading, with a separate checkpoint. Send continuously at the selected speed. |
| Stop | Let the in-flight delivery attempt settle, then pause before another send. Keep the first unconfirmed reading pending. |
| Resume | Continue the stopped run automatically from its checkpoint at the selected speed. Accept positive fractional rates in readings per second. |
| Step | While stopped, attempt one pending reading. Show the outcome and stay stopped, or show completion after the last acknowledgement. |

Show the selected UTC window, playback state, speed, next pending observation and last acknowledged observation. Show delivery errors alongside the pending reading. A failed step or retry follows the acknowledgement rules in section 8.1.

Display each observation’s local date and time first, with the browser’s IANA zone and the corresponding UTC date and time alongside it. Detect the zone client-side with `Intl.DateTimeFormat().resolvedOptions().timeZone` and format the original timestamp using the offset in effect on the observation date. Window boundaries, event payloads and checkpoints use UTC.

#### Service directory and embedded view

On first load, show a simple list of service links and a **Links / Single view / View all** switch. In **Links** mode, open a service only when its link is selected. Keep service iframes unloaded. Use the active Compose project's published addresses, including host port overrides. Document the dashboard's own local URL in the README.

| Pipeline component | Dashboard destination |
|---|---|
| Mock sensor | Replay controller |
| Grafana and ClickHouse | Weather dashboard in Grafana and a separate link to the ClickHouse HTTP query interface |
| Kafka | Redpanda Console for topics, messages and consumer lag |
| Airflow and dbt | Airflow for DAG runs, task logs and transform results |
| Raw sink and MinIO | MinIO Console for raw Parquet and published marts, plus the Compose command for raw-sink logs |
| PostgreSQL | Local connection details for a PostgreSQL client, with credentials sourced from the project environment |
| Ingestion gateway | Gateway HTTP API documentation |

In **Single view**, a service selector shows one interface at a time. Switching services replaces the embedded panel. Selecting MinIO launches its console in a separate window and leaves the selector available. Provide an explicit launch link for popup blockers and reopening. Restoring the dashboard on refresh does not launch a window.

Selecting **View all** opens every embeddable service interface and the replay controller together in a single scrollable grid on the same page. Populate all panels from that one action. Switching back to **Links** closes the embedded panels and restores the link list. Keep an **Open in new tab** link visible for each web service, including when an iframe is blocked, a login is required or the service is offline. Check framing support against the actual deployed service versions during implementation. Use a link-only tile where embedding is unsupported. Each service handles its own sign-in.

#### Milestone 8 acceptance checks

1. In an isolated Compose project with fault injection disabled, start a short window from the page and observe multiple Kafka records without pressing Step. Stop, verify the count holds, then step once and verify exactly one additional record. Resume at a different speed and verify delivery continues from the next pending reading through completion.
2. Refresh the page mid-run and compare its state with `replayctl status`. Start a new replay of the same window and verify it begins at the first reading with a separate checkpoint. For a failed step, verify the page shows the error and the same pending event as the CLI.
3. In a browser set to `America/Chicago`, verify that `2006-12-17T00:05:00Z` displays as December 16 at 6:05 PM CST and that `2006-07-17T00:05:00Z` displays as July 16 at 7:05 PM CDT. Switch the browser zone to UTC and verify both displayed dates and times agree with the original UTC values.
4. Run Compose with a host port override and open every service destination from the directory. Verify each URL targets the active project. Confirm the default Links view creates zero service iframes. Select View all once and verify every supported interface appears together without another click. Check direct access from a link-only or sign-in tile. Switch back to Links during playback and verify the frames close and the same replay continues.

## 9. Milestones

Each milestone ends with a check you can run.

| # | Build | Done when |
|---|---|---|
| 1 | Compose file with Kafka, Redpanda Console, MinIO, PostgreSQL | All four are healthy, the topic and bucket exist, reference tables are seeded |
| 2 | Mock sensor and gateway | Events appear in the topic in Redpanda Console with the contract's shape |
| 3 | Raw sink | Parquet files appear under `raw/weather_observations/`, and a DuckDB query over them returns the expected row count |
| 4 | Airflow with `ingest_reference_data` | Snapshots appear under `raw/reference/`, and a rerun for the same date leaves one file |
| 5 | dbt models and `transform_weather` | `dbt build` passes, and `mart_daily_weather` for a chosen date matches a manual calculation from the source file |
| 6 | ClickHouse and Grafana | The dashboard updates as events arrive, and the alert fires when you lower the temperature band |
| 7 | Failure drills (section 10) | Each drill has a written note of what happened and why |
| 8 | Pipeline dashboard and replay controls | The playback, checkpoint, time-zone, service navigation and embedded-view checks in section 8.11 pass. |

## 10. Failure drills

The [completed drill record](failure-drills.md) includes predictions and observed results for each scenario.

1. **Kill the raw sink mid-batch and restart it.** Interrupt a flush after its first Parquet write and before offset commit. After restart, verify the sink used the saved ranges, current files contain each source partition and offset exactly once, and the marts contain no duplicate readings.
2. **Stop the raw sink for ten minutes while the sensor runs.** Watch consumer lag grow in Redpanda Console, then drain after restart.
3. **Reset the `raw-sink` consumer group to the earliest offset.** Verify that the current objects cover every original (partition, offset) exactly once. Check retained object versions separately.
4. **Rerun `ingest_reference_data` for a past date.** There should still be one snapshot for that date.
5. **Delete the DuckDB file and rerun `transform_weather`.** Every mart should rebuild from raw.
6. **Raise `DUPLICATE_RATE` to 0.2.** Raw row counts rise, mart totals stay the same.
7. **Add a field to the event.** Find which components break and which carry on, then decide whether it needed a `v2` topic.
8. **Send a reading with a negative precipitation amount straight to the gateway.** It should reach raw, and a dbt test should fail.
9. **Compare paths.** Hold background merges during a duplicate replay. After both consumers catch up and dbt rebuilds, verify the live view returns one row per station and event time and its daily precipitation matches `mart_daily_weather`. Resume merges after the check.
10. **Replay the same week twice with the same reference data.** Save daily weather summaries after the first run. After the second run drains and the marts rebuild, every date and both statistics must match the saved results. Raw retains both arrivals.

11. **Replay a short window at two speeds.** With fault injection disabled, replay the same ten minutes at 0.2 and 60 rows per second. After each pass, wait for both Kafka consumers to catch up and confirm that the final reading is present in raw Parquet before triggering the transform. Verify the same ordered event IDs and source times at both speeds, different arrival spacing, and identical daily precipitation after each completed transform.

12. **Interrupt delivery confirmation.** Stop Kafka before sending a reading. Verify the gateway returns 503 after its deadline and the checkpoint stays put. Restart Kafka and verify the retry receives 202 and advances the checkpoint. Separately, drop a successful HTTP response after the broker acknowledges the write. Verify the retry uses the same event ID and the reading counts once in both reporting paths.
13. **Reject and correct a malformed reading.** With fault injection disabled, replay a short fixture containing an invalid station ID (null). Verify the gateway returns 422, the rejected row produces no Kafka record, the sensor logs the row and error, and later rows wait. Correct the fixture in place and resume. Verify the corrected row receives 202 before the replay continues and every expected event ID reaches Kafka.

14. **Step across the UTC day boundary.** With fault injection disabled, start the sensor paused on a window beginning at 2006-12-19 23:55 UTC. Step twice. After each step, verify one additional accepted reading in Kafka and that the sensor remains paused. Resume the same run at a different rate and verify it continues at 00:05 UTC. Once raw data has flushed, run the transform and check that the two stepped readings appear on their respective UTC dates.

## 11. Stretch goals

- Three Kafka brokers with replication factor 3, then stop one broker while the pipeline runs.
- Replace the Python raw sink with a Kafka Connect S3 sink connector.
- Replay multiple stations and observe partition assignment.
- Schema registry with a JSON Schema or Avro contract enforced at the gateway.
- Dead-letter topic for readings that fail validation.
- GitHub Actions: lint, DAG parse check, `dbt build` against a small fixture dataset.
- Incremental dbt models partitioned by event date.
- Point dbt at a Snowflake or BigQuery trial in place of DuckDB.
- A separate alerting consumer that posts to a webhook.

## 12. Validation pending

- Measure the weekly disk footprint after building the services and running the default replay.
