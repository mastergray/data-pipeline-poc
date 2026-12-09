# Reading the weather pipeline source

Start with a question. **When the dashboard says a reading was delivered, where is that reading?** At that instant the sensor has received the gateway’s confirmation that Kafka acknowledged it. ClickHouse and the raw sink each read Kafka at their own pace. The daily report has a third schedule, controlled by Airflow. These boundaries explain why different screens can show different amounts of progress.

## Trace a step through the Python code

| Open | Find | What to look for |
|---|---|---|
| [Dashboard HTTP adapter](../dashboard/server.py) | `Handler.forward` | A browser command goes to the sensor’s internal control endpoint. Reloading the browser asks for status again. The sensor owns the cursor. |
| [Replay loop](../mock_sensor/replay.py) | `Control.do_POST`, then `Replay.send` | Step attempts one pending row. The replay loop also calls the same send method during continuous playback. Find the HTTP 202 check and notice which branch calls `save`. |
| [Gateway](../gateway/app.py) | `Reading`, then `receive` | Validation happens before publication. The station and UTC sample time determine the event ID. Look for the delivery callback and the loop that waits for it before returning to the sensor. |
| [Raw consumer](../raw_sink/sink.py) | `main`, then `remember`, `publish`, and `recover` | The journal goes to local SQLite, the rows to MinIO, and the committed offsets to Kafka. Follow those writes in order to see what survives an interruption. |

### Read the replay state as a worked example

Suppose the first three source rows are **A**, **B**, and **C**, and fault injection holds A for later delivery. After `prepare` schedules B, `cursor` can already point to C. The `held` list still contains A’s index, and `ready` contains B’s index. Saving only the cursor here would lose the information needed to deliver A and B. This is why `Replay.save` writes the queues together.

Now suppose Kafka accepts B but the gateway’s HTTP response never reaches the sensor. B stays pending. A retry can create a second Kafka record with a new offset and the same event ID. The producer’s idempotence setting handles retries inside the Kafka producer; the sensor’s second HTTP request is a separate publication. The [delivery test](../tests/test_milestone2.py) exercises this exact boundary with a proxy that drops a successful response.

## Follow the two consumers

**For the live path**, start near the bottom of the [ClickHouse initialization SQL](../clickhouse/init/01_tables.sql). Follow `ingest_arrivals` into `arrivals`, then `store_observations` into `weather_observations`. One table identifies a Kafka record by partition and offset. The other identifies a measurement by station and event time. With the two copies of B above, the arrival panel can count two while the weather panels count one. Open the [Grafana dashboard definition](../grafana/dashboards/weather.json) and search for `rawSql` to see which view each panel queries.

**For the batch path**, read the [station snapshot task](../airflow/dags/ingest_reference_data.py) and the [transform task](../airflow/dags/transform_weather.py). The first supplies station metadata. The second invokes dbt, which runs SQL in DuckDB over Parquet stored in MinIO. Follow the `ref()` calls from the [daily mart](../dbt/models/marts/mart_daily_weather.sql) back through the [station join](../dbt/models/intermediate/int_observations_enriched.sql) to the [staging model](../dbt/models/staging/stg_weather_observations.sql). That model ranks arrivals per event ID and keeps one B. The mart builds a row for each expected time slot before joining the observations, so a missing reading still contributes to the missing-slot count.

**Check your understanding:** if the sink crashes after its first Parquet write but before committing offsets, what key will it write on restart? Trace the partition, UTC event date and first offset through `recover` and `publish`. Reconstructing the original batch produces the same key. MinIO may retain an older version while readers see one current object. The [raw-sink recovery test](../tests/test_milestone3.py) checks both the current rows and the version counts.

## Conventions used in the Python modules

- **Start at the entry point.** Compose starts separate processes. In the sensor and raw sink, the module’s `__main__` block leads to the running loop. In the gateway, FastAPI dispatches to decorated handlers. In Airflow, the DAG declares the schedule and the nested task performs the work.
- **Read a docstring as a contract.** Class docstrings identify who owns state. Method and function docstrings identify what gets read, written, acknowledged or returned. For example, `Replay.next_row` peeks and `Replay.send` can advance progress.
- **Track the clock and units.** The source timestamp determines the weather day. The gateway records arrival time. The sensor uses a monotonic clock for elapsed-time deadlines. Constructor field comments and annotations identify those meanings where values might otherwise look interchangeable.

For a real station reading to follow on your own machine, use the [README walkthrough](../README.md#learn-the-pipeline-by-following-one-reading).
