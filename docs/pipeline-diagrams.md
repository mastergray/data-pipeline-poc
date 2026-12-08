# Weather pipeline diagrams

[Open the five-page diagram PDF](pipeline-diagrams.pdf)

These diagrams describe the planned local Docker Compose stack. The default replay covers December 17–23, 2006 UTC at NOAA’s Champaign 9 SW station. Each source row represents a five-minute weather observation. [Project specification](spec.md)

## End-to-end pipeline

Trace a reading from the station file to either the live dashboard or the daily report. Solid arrows show data movement. Dashed arrows show control or inspection.

```mermaid
flowchart TD
    file["NOAA station file"] --> sensor["Mock sensor"]
    cli["replayctl"] -.-> sensor
    sensor -->|HTTP| gateway["FastAPI gateway"]
    gateway -->|Station-keyed JSON| kafka[("Kafka · weather.observations.v1")]
    console["Redpanda Console"] -.->|Inspect topic and lag| kafka
    kafka -->|Consumer group raw-sink| sink["Raw sink"]
    kafka -->|Consumer group clickhouse| ch[("ClickHouse")]
    ch --> grafana["Grafana dashboard and alerts"]
    sink --> raw[("MinIO · raw observations")]
    postgres[("PostgreSQL · stations")] --> ingest["Airflow · daily reference ingest"]
    ingest --> ref[("MinIO · station snapshots")]
    raw --> transform["dbt on DuckDB"]
    ref --> transform
    airflow["Airflow · transform_weather"] -.->|Run build and tests| transform
    transform --> mart[("MinIO · daily weather Parquet")]
```

## Replay controls and delivery

The sensor preserves the original event time at every playback speed. Pausing affects the next send after any in-flight request settles. Kafka consumers and Airflow continue on wall time.

```mermaid
sequenceDiagram
    actor Operator
    participant S as Mock sensor
    participant G as Gateway
    participant K as Kafka
    Operator->>S: replayctl pause, then status
    S-->>Operator: State, rate and next UTC timestamp
    Operator->>S: replayctl step
    S->>G: POST /readings
    alt Invalid reading
        G-->>S: 422
        S-->>Operator: Pause at row and report validation error
    else Valid reading
        G->>K: Publish with event ID and ingestion timestamp
        alt Broker confirms delivery
            K-->>G: Acknowledgement
            G-->>S: 202
            S->>S: Mark delivered and update checkpoint
            S-->>Operator: Step complete, still paused
        else Delivery fails or times out
            G-->>S: 503
            S-->>Operator: Step failed, reading still pending
        end
    end
```

During continuous playback, the sensor retries transient failures with backoff. A lost acknowledgement can cause a resend with the same event ID. The checkpoint keeps the first unconfirmed source row, including rows held for late delivery.

## Raw storage and crash recovery

```mermaid
flowchart TD
    poll["Raw sink reads Kafka"] --> known{"Previously recorded batch?"}
    known -->|No| buffer["Buffer up to 5,000 records or 30 seconds"]
    buffer --> save["Persist start and end offsets per partition"]
    known -->|Yes| recover["Reread saved offset ranges"]
    recover -->|Range expired| stop["Report missing offsets and stop"]
    save --> write["Group by UTC event date and Kafka partition"]
    recover -->|Range available| write
    write --> files[("MinIO · Parquet objects keyed by first offset")]
    files -->|All writes succeed| commit["Commit consumer offsets"]
    commit --> poll
```

A restarted sink rewrites the same object keys for a saved batch. Replaying the sensor creates new Kafka offsets and additional raw files. Kafka retains records for seven days from broker ingestion. MinIO keeps current objects and makes superseded versions eligible for cleanup after seven days.

## Batch orchestration and daily reports

```mermaid
flowchart TD
    stations[("PostgreSQL stations")] --> daily["Airflow · ingest_reference_data daily"]
    daily --> snapshots[("MinIO · dated reference snapshots")]
    daily -.->|Reference asset updated| build["Airflow · transform_weather"]
    clock["Hourly schedule"] -.-> build
    build -.->|dbt build on DuckDB| models
    subgraph models["DuckDB models"]
        obs["stg_weather_observations · earliest arrival per event ID"]
        meta["stg_stations · latest snapshot"]
        obs --> enriched["int_observations_enriched · join by station"]
        meta --> enriched
        enriched --> summary["mart_daily_weather · one row per station and UTC date"]
    end
    raw[("MinIO · raw observations")] --> obs
    snapshots --> meta
    summary --> output[("MinIO · marts Parquet")]
```

The mart reports mean, minimum and maximum air temperature, total precipitation, and coverage for each variable. Tests check event uniqueness, station joins and expected five-minute slots within the replay window. A failing test fails the Airflow task. Task logs remain available for seven days after the run finishes.

## Live measurements, arrival rate and alerts

```mermaid
flowchart TD
    topic[("Kafka · weather.observations.v1")] --> engine["ClickHouse Kafka engine · JSONEachRow"]
    engine --> mv["Materialized view"]
    mv --> table[("ReplacingMergeTree · weather_observations")]
    table --> unique["FINAL view · one row per station and event time"]
    unique --> panels["Grafana · latest temperature, hourly rolling mean, precipitation"]
    unique --> alert["Grafana · evaluate temperature band by event time"]
    engine -.->|Count arrivals including resends| rate["Arrival-rate metric by ingestion time"]
    rate --> throughput["Grafana · events per second"]
```

The dashboard anchors its measurement panels to the latest event time in the replay. The temperature alert fires on the sixth consecutive out-of-band five-minute slot. A missing slot, null measurement or in-band reading breaks the streak. The arrival-rate branch shows the required metric; its ClickHouse storage schema is an implementation detail.
