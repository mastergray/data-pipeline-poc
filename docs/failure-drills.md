# Weather pipeline failure drills

## Predictions

| Drill | Expected behavior |
|---|---|
| 1. Crash after the first Parquet write | Kafka offsets stay uncommitted. Recovery reuses journaled batch boundaries and the mart counts each observation once. |
| 2. Stop the sink for ten minutes | Kafka retains arrivals. Consumer lag grows during the outage and drains after restart. |
| 3. Rewind the sink | Rewriting the same object keys creates retained versions. Each partition and offset appears once across current objects. |
| 4. Rerun a reference snapshot | The logical date selects the same object key. A rerun publishes a new version. |
| 5. Remove the local DuckDB file | The transform rebuilds the same daily statistics from MinIO. |
| 6. Inject 20% duplicates | Resends increase the arrival count. Daily summaries stay stable. |
| 7. Add an optional field | The strict HTTP contract rejects the field. Kafka can carry it, raw Parquet can preserve it, and existing reporting projections can ignore it. |
| 8. Send negative precipitation | The gateway accepts the number. The raw sink preserves it and dbt blocks publication. |
| 9. Hold ClickHouse merges | Query-time deduplication keeps live daily totals consistent with the batch mart. |
| 10. Replay the week twice | Both deliveries remain in raw. The seven station-day summaries match after rebuilding. |
| 11. Change replay speed | Arrival spacing changes. Event IDs, source times and daily precipitation stay stable. |
| 12. Interrupt acknowledgement | A broker failure leaves the checkpoint pending. Losing an HTTP acknowledgement after a successful publish permits a duplicate on retry. |
| 13. Correct an invalid station | A JSON null station earns HTTP 422. The sensor waits on that row until correction. |
| 14. Step across UTC midnight | Each step sends one event and stays paused. The batch report assigns the observations to their respective UTC dates. |

## Observations

| Drill | Observed outcome and explanation |
|---|---|
| 1. Mid-batch crash | On the second week pass, the sink exited after its first Parquet PUT. Kafka still showed committed offset 2,016 and log end 4,032. Restarting recovered the saved ranges. MinIO held 55 current raw keys and 56 versions, and the rebuilt seven-day report matched the first pass row for row. |
| 2. Ten-minute outage | The sink began at offset 1 with zero lag. At 30, 300 and 600 seconds its lag was 82, 782 and 1,561. The sensor continued at 2.6 rows/s while Kafka retained the records. After restart and completion of the week, Redpanda Console and the Kafka CLI both showed offset 2,016 and zero lag. |
| 3. Rewind | Resetting all three raw-sink partitions to their earliest offsets increased raw object versions from 87 to 173. The same 86 current keys contained 6,442 rows, 6,442 distinct partition-offset pairs and 2,016 distinct event IDs. The rebuilt report still matched the baseline. The journal reproduced every original object boundary. |
| 4. Past-date snapshot | Clearing the December 17 snapshot task after adding a fixture station produced two versions of the same key and one current file. The current version contained both stations. The logical date determines the path. |
| 5. Lost DuckDB file | After deleting the drill database, the Airflow transform reproduced every report row, including a full day, partial days and missing values. Its inputs were the reference and observation Parquet in MinIO. |
| 6. 20% duplicate injection | The third pass delivered 2,410 arrivals for 2,016 source rows, including 394 resends (19.5%). Cumulative arrivals rose to 6,442. All seven daily rows matched the first-pass report. |
| 7. Optional field | The gateway rejected `quality_flag` with 422. Publishing the enriched event directly to Kafka preserved `quality_flag=reviewed` in raw Parquet. ClickHouse and dbt both reported its 0.5 mm measurement. An optional additive field can stay on the v1 topic if the gateway explicitly accepts it before producers send it. The existing HTTP contract needs that change. |
| 8. Negative precipitation | The gateway returned 202 for −1 mm on a new event ID, and raw contained −1. The dbt `valid_weather_readings` test failed. The previously published mart retained its MinIO version. The live path can expose invalid measurements before this batch check runs. |
| 9. Held merges | With observation-table merges stopped throughout both duplicate replays, ClickHouse returned 2,016 distinct weather observations. Each day's count, mean temperature and total precipitation agreed with dbt, including 18.0 mm on December 21. The live view applies deduplication at query time. Merges were resumed before the rewind. |
| 10. Identical week twice | The first pass produced 2,016 readings. All seven daily rows matched an independent calculation from the NOAA file, including daily count, mean, minimum, maximum and total precipitation. The second pass doubled raw arrivals to 4,032, while the live view still contained 2,016 observations and the full daily report was identical. |
| 11. Replay speed | For 00:00 and 00:05 UTC on December 17, arrival spacing was 4.981 s at 0.2 rows/s and 0.021 s at 60 rows/s. Both passes produced the same two ordered IDs and UTC source times. Rebuilding after each flush gave the same 11.45 °C daily mean and 0 mm of precipitation. |
| 12. Lost acknowledgement | With Kafka stopped, the sensor received 503 and held its cursor. After Kafka recovered, the proxy swallowed a confirmed 202. Retrying yielded two raw arrivals for 00:00 with the same ID. The 00:05 event appeared once. ClickHouse and the mart both counted two distinct observations, with 0.2 mm total in the mart. |
| 13. Malformed station | A null station caused 422 and a sensor log entry identifying the pending row. The raw and live arrival counts stayed at seven until correction and successful publication. The corrected 00:00 reading reached Kafka before 00:05. |
| 14. UTC boundary | With faults disabled, stepping twice sent 23:55 UTC on December 19 and 00:00 on December 20. Each step added exactly one arrival and left the sensor paused. Resuming at 3 rows/s sent 00:05. The rebuilt report counted one temperature on December 19 and two on December 20. |

## Running the checks

Use a disposable Compose project with its own volumes, replay ID and host ports for these drills. The commands below assume the shell's `COMPOSE_PROJECT_NAME` and `COMPOSE_FILE` already identify that project. Use the NOAA Champaign source and the December 17–23, 2006 UTC window. Save the first successful daily report before injecting faults. For each comparison, wait for both consumers to catch up, verify the final Kafka offset in raw Parquet, and trigger a fresh `transform_weather` run.

- **Lag.** After the first sink commit, open **Consumer Groups → raw-sink** in Redpanda Console. Stop `raw-sink`, keep the sensor publishing for 600 seconds, then start the sink and inspect the same partition. The group can show zero assigned members because this sink assigns partitions explicitly. The committed offset and the log end give its lag.
- **Crash and rewind.** Run `tests/test_milestone3.py` using the README acceptance-test instructions. It exits immediately after a real S3 write, before the Kafka offset commit. It checks recovered rows and keys, rewinds the group, and inspects historical S3 versions separately from current files.
- **Week replay.** Start with fault injection disabled. After the first pass, set a fresh `REPLAY_ID` for the same window, recreate the sensor and replay the week again. Repeat with another ID and `DUPLICATE_RATE=0.2`. Count all raw rows, distinct partition-offset pairs and distinct event IDs. Compare all columns of the seven exported day rows after each rebuild.
- **Live versus batch.** Hold merges with `SYSTEM STOP MERGES weather.weather_observations` in the drill ClickHouse service. Compare daily counts, mean temperature and total precipitation from `weather.measurements` to the rebuilt mart. Resume with `SYSTEM START MERGES weather.weather_observations`.
- **Delivery ambiguity.** Put a one-shot HTTP forwarding proxy between the drill sensor and gateway. Forward the request, read the gateway's 202, then close the connection before returning that response to the sensor. Inspect the pending event time, step again, and group raw records by event ID. Stopping Kafka before the first publish exercises the separate pre-acknowledgement failure.
- **Malformed station.** The whitespace-delimited NOAA input has no JSON null token. For this drill the proxy translated a fixture-only station marker into JSON null. Correct the marker in the source file and retry the pending row. The gateway performs its usual validation.
- **Contract and data quality.** Send an extra field through HTTP, then publish the equivalent enriched event directly to the drill topic to exercise downstream readers independently. Test negative precipitation on a fresh event ID so deduplication cannot hide it. Record the published mart's MinIO version before and after the failed transform.
