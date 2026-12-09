# Weather data pipeline POC

Replay NOAA station observations through Kafka into live ClickHouse dashboards and daily weather reports built with dbt and DuckDB. The [specification and milestones](docs/spec.md) describe the design. See the [diagram guide](docs/pipeline-diagrams.md) or [diagram PDF](docs/pipeline-diagrams.pdf) for the subsystem flows.

## Learn the pipeline by following one reading

The [source code guide](docs/code-guide.md) traces a Step command through the Python methods, then follows its Kafka record through both consumers.

Start with the first row of the [small weather fixture](tests/fixtures/champaign.txt). Station `54808` measured **11.5 °C and 0.0 mm of precipitation at 00:00 UTC on December 17, 2006**. Follow that row through the code in this order.

1. **Replay the measurement.** In `Replay.send`, the sensor turns the NOAA columns into a JSON request. It uses the historical UTC time even if you click **Step** today. It converts the missing-value sentinel to JSON null and preserves the measured zero. Look at `prepare` to see how deliberate delays and duplicates affect which row it sends next. [Replay loop](mock_sensor/replay.py)
2. **Accept it into Kafka.** In `receive`, the gateway adds today's ingestion timestamp and an event ID derived from the station and the normalized observation time. It publishes to `weather.observations.v1` using the station ID as the Kafka key. An **offset** is a record's position within one partition. If the broker accepts the record but the HTTP response is lost, the sensor can send it again. That second arrival gets another offset and the same event ID. [Gateway](gateway/app.py) · [Lost-response test](tests/test_milestone2.py)
3. **Follow the live branch.** ClickHouse consumes the topic independently. Read the SQL starting at `kafka_observations` near the bottom, then follow the materialized views into `arrivals` and `weather_observations`. The arrival-rate panel can count both sends. The temperature panel queries `measurements`, which picks one reading for the station and sample time even before the database finishes merging rows. [ClickHouse tables and views](clickhouse/init/01_tables.sql) · [Grafana panel queries](grafana/dashboards/weather.json)
4. **Follow the raw branch.** In the separate `raw-sink` consumer group, `main` collects a batch and `publish` writes Parquet under the observation's UTC date in MinIO. This path preserves both Kafka arrivals, including their offsets. Read `remember` and `recover` together to see how the sink reconstructs the same files if it crashes between an object write and an offset commit. [Raw sink](raw_sink/sink.py) · [Crash-and-rewind test](tests/test_milestone3.py)
5. **Build a daily report.** Airflow snapshots PostgreSQL station metadata into MinIO. An hourly schedule or a station snapshot asset event triggers the transform. dbt reads raw Parquet through DuckDB, keeps the earliest arrival per event ID, joins station metadata, and aggregates over the expected five-minute slots. For a full day with **only this reading**, the mart reports 288 expected slots, one observed precipitation value, 287 missing, and a total of **0.0 mm**. With every precipitation value missing, the total is **null**. [Snapshot task](airflow/dags/ingest_reference_data.py) · [Transform task](airflow/dags/transform_weather.py) · [Deduplication](dbt/models/staging/stg_weather_observations.sql) · [Daily aggregation](dbt/models/marts/mart_daily_weather.sql)

**Try it on the running stack.** In the replay controller, note the next observation time, then click **Step** once while stopped. Find that timestamp in Redpanda Console under **Topics → weather.observations.v1 → Messages** and compare it with Grafana's latest reading. The two screens show different stages of the same delivery. For the batch path, wait for the raw sink's commit in `docker compose logs --tail 10 raw-sink`, then use the [daily report instructions](#build-the-daily-weather-report-milestone-5). A single step can reach the live dashboard before it appears in the daily report because the raw sink buffers records and Airflow runs on its own schedule.

## Open the pipeline dashboard

With the station file and `.env` in place (see the setup sections below), start the stack and open the [local dashboard](http://localhost:8180). To use another port, set `DASHBOARD_PORT` in `.env`.

```sh
docker compose up --build -d
docker compose port dashboard 8080
```

| Mode | How it works |
|---|---|
| Links | Open individual tools from the service directory. |
| Single view | Use the service selector to display one screen in the current tab. The selected page scrolls inside its panel while the selector stays visible. Selecting MinIO launches a separate console window. A link in the panel lets you reopen it. |
| View all | Load the six embeddable interfaces together. The MinIO tile opens its console in a separate tab. |

Each service handles its own sign-in. See [Dashboard logins and credential recovery](#dashboard-logins-and-credential-recovery). The database connection details and raw-sink log command are below the directory.

Open **Replay controller** to select a UTC window and a speed in readings per second. **Start new replay** starts at the beginning of that window using a fresh checkpoint. **Stop** pauses after the current delivery attempt. **Resume** continues automatically, and **Step** sends one pending observation. Closing the page leaves playback running. The timestamps show browser-local and UTC dates. A checkpoint created before Milestone 8 shows its last acknowledged time after the next successful delivery. The active window in Airflow still comes from `START_DATE` and `END_DATE` in Compose.

## Dashboard logins and credential recovery

On first setup, run the following from the project directory. It creates a private local configuration if one does not already exist. Edit `.env` and set `MINIO_ROOT_PASSWORD` (at least eight characters) and `POSTGRES_PASSWORD` before starting Compose. Open the service from the pipeline dashboard to use the port configured for this project.

```sh
test -e .env || (umask 077 && cp .env.example .env)
```

| Screen | Sign-in on this local stack |
|---|---|
| Pipeline dashboard and replay controller | Open directly. Both use local access without a user account. |
| Redpanda Console | Open directly to inspect Kafka. The local broker and console use no login. |
| Gateway API docs | Open directly. The local gateway accepts requests without an API key. |
| ClickHouse query interface | Use `weather_reader` with an empty password. The initialization SQL provisions this read-only account for `weather.*`. |
| Grafana | The weather dashboard allows anonymous Viewer access. Use the admin account for administration. |
| Airflow | Use `admin` and the password generated on first startup. |
| MinIO Console | Use `MINIO_ROOT_USER` (default `weatheradmin`) and `MINIO_ROOT_PASSWORD` from `.env`. |
| PostgreSQL client | Use `POSTGRES_USER`, `POSTGRES_DB` and `POSTGRES_PASSWORD` from `.env`. The default user and database are both `weather`. |

Run credential lookups in a private terminal. If `.env` itself is missing, Compose may fail before it can run a lookup. Use `docker ps --format '{{.Names}}'` to find this project's running container and substitute `docker exec <container-name>` for `docker compose exec -T <service>` in the lookup commands below. Restore recovered values to the corresponding keys in `.env`.

### MinIO

To display the running console's username and password, in that order:

```sh
docker compose exec -T minio printenv MINIO_ROOT_USER MINIO_ROOT_PASSWORD
```

If the original credentials are unavailable, set a new root password in `.env` and run `docker compose up -d minio minio-init raw-sink airflow`. Compose supplies the updated credentials to the server, the bucket initialization job and both pipeline clients. The lake objects live on the existing MinIO volume.

### Airflow

Standalone Airflow stores its Simple Auth Manager credentials on the `airflow-home` volume. Read the username-to-password mapping with:

```sh
docker compose exec -T airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

If the file is missing, restart the service with `docker compose restart airflow`, wait for it to become healthy, then repeat the lookup. To rotate an existing password, update that user's value in the JSON file on the volume and restart Airflow. [Airflow Simple Auth Manager](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/auth-manager/simple/index.html)

### Grafana administration

On a fresh Grafana data volume, sign in with the initial username `admin` and password `admin`, then choose a new password at the prompt. If you lose the changed password, reset it against the existing Grafana database. Run this in Bash and enter the new password at the hidden prompt. [Grafana first sign-in](https://grafana.com/docs/grafana/latest/setup-grafana/sign-in-to-grafana/)

```bash
read -rsp 'New Grafana admin password: ' grafana_password && echo
printf '%s\n' "$grafana_password" | docker compose exec -T grafana grafana cli \
  --homepath /usr/share/grafana --config /etc/grafana/grafana.ini \
  admin reset-admin-password --password-from-stdin
unset grafana_password
```

### PostgreSQL

For the credentials supplied to the running container, use:

```sh
docker compose exec -T postgres printenv POSTGRES_USER POSTGRES_DB POSTGRES_PASSWORD
```

PostgreSQL applies the initial password when it creates the database volume. If the stored database password has since changed and is lost, open a local socket session as the configured database administrator:

```sh
docker compose exec postgres sh -c 'exec psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

At the `psql` prompt, enter `\password`, supply the new password twice, then enter `\q`. Set the same `POSTGRES_PASSWORD` in `.env` and run `docker compose up -d postgres airflow` to synchronize the container configuration and Airflow client.

## Development status

The local stack supports replay, raw storage, daily reports and live monitoring. The [Milestone 7 drill record](docs/failure-drills.md) covers outage recovery, repeated week-long replays, and the difference between Kafka arrivals and distinct weather observations.

Milestone 1 defines Kafka, Redpanda Console, MinIO and PostgreSQL. Two one-shot Compose jobs provision the Kafka topic and the versioned lake bucket. PostgreSQL loads the station seed on first initialization of its data volume. During the local image build, the [MinIO Dockerfile](minio/Dockerfile) downloads a pinned upstream release and compiles the server. This repository ships the build instructions.

## Start Milestone 1

Copy `.env.example` to `.env` on first setup and assign both passwords (at least eight characters for MinIO). The published ports bind to loopback. Start the stack from this directory:

```sh
docker compose up --build -d kafka-ui postgres minio-init
docker compose wait kafka-init minio-init
docker compose ps -a
```

The two init jobs should exit with status 0 and the four services should report healthy. Redpanda Console is available on port 8081, MinIO Console on 9001. Named volumes preserve data across `docker compose down` and subsequent starts.

## Milestone 1 acceptance tests

Run the tests with Python 3 and the AWS CLI installed on the host. Supply the local MinIO credentials in the test shell:

```sh
set -a
. ./.env
set +a
export AWS_ACCESS_KEY_ID="$MINIO_ROOT_USER"
export AWS_SECRET_ACCESS_KEY="$MINIO_ROOT_PASSWORD"
export AWS_DEFAULT_REGION=us-east-1
python3 -m unittest discover -s tests -p test_milestone1.py -v
```

The checks inspect service health, Kafka topic settings, MinIO bucket configuration, and seeded PostgreSQL station metadata. They read the running stack without starting services or modifying volumes.

## Start Milestone 2

Download the historical station file once into the git-ignored data directory. The checksum identifies the input used during development.

```sh
station_file=CRNS0101-05-2006-IL_Champaign_9_SW.txt
curl --fail --location "https://www.ncei.noaa.gov/pub/data/uscrn/products/subhourly01/2006/$station_file" -o "data/$station_file"
sha256sum "data/$station_file"
# b3901b8d8513a9fe76044cfb6e09b62599ebc2007f03c2d86231798812605568
docker compose up --build -d --wait mock-sensor
./scripts/replayctl status
./scripts/replayctl step
```

The sensor starts paused. Open `weather.observations.v1` in Redpanda Console on port 8081 to inspect the keyed JSON. The gateway listens on port 8000. Use `./scripts/replayctl resume --rate 5` for continuous replay and `./scripts/replayctl pause` to pause between sends.

Set replay options in `.env` and rerun `docker compose up -d mock-sensor` to apply them. The default UTC window runs from December 17 inclusive to December 24 exclusive. Set `START_DATE` and `END_DATE` to select a window, or leave `END_DATE=` empty to run through the end of the file. Set `DUPLICATE_RATE=0` and `LATE_RATE=0` for strict source order. A new `REPLAY_ID` starts a fresh checkpoint for the selected window. Restore the previous ID and window to continue that replay. After a validation error, correct the pending source row in place and issue `step` or `resume`.

## Milestone 2 acceptance test

```sh
python3 -m unittest discover -s tests -p test_milestone2.py -v
```

This test creates a disposable Compose project with a short fixture derived from the NOAA station file. It reads an actual Kafka record, interrupts and restarts the isolated broker, checks the sensor checkpoint across a restart, corrects an invalid station and measurement, and verifies a missing observation reaches Kafka as JSON null. A test proxy drops a confirmed response so the retry can be checked against the original event ID. It removes its own containers and volumes afterward.

## Start Milestone 3

```sh
docker compose up --build -d raw-sink
docker compose logs -f raw-sink
```

The sink consumes existing and new observations from `weather.observations.v1`. It flushes after 5,000 records or 30 seconds from the first buffered record. In MinIO Console, open `lake/raw/weather_observations/` and select a UTC event date. Each Parquet row retains its original event fields and adds the Kafka partition and offset. Replayed observations with the same event ID remain separate arrivals.

Keep the `raw-sink-state` volume with the Kafka and MinIO volumes. It stores the SQLite journal of original batch boundaries. The single sink instance reads all three partitions and commits offsets to the `raw-sink` group. Stop it before resetting that group. On restart it reuses recorded boundaries and object keys. A required range that has expired from Kafka stops recovery and identifies the affected partition in the logs.

## Milestone 3 acceptance test

With the local MinIO credentials exported as in Milestone 1, run:

```sh
uv run --no-project --with boto3 --with duckdb python -m unittest discover -s tests -p test_milestone3.py -v
```

The test creates its own Kafka and MinIO volumes. It interrupts the sink after one object write, appends another arrival, restarts the sink, and rewinds the consumer group. DuckDB reads the current Parquet objects downloaded from the test bucket and checks values, duplicates, nulls, dates and offsets. The test also counts all retained object versions before and after the rewind. A final drill expires a required offset and verifies that recovery stops.

## Start Milestone 4

```sh
docker compose up --build -d --wait airflow
docker compose port airflow 8080
```

Open the reported loopback port for the Airflow UI. The default host port is 8080. Set `AIRFLOW_UI_PORT` in `.env` to use another port. Standalone stores its login information in `/opt/airflow/simple_auth_manager_passwords.json.generated` inside the container. The `airflow-home` volume holds the scheduler database and task logs.

The daily UTC DAG `ingest_reference_data` snapshots the full PostgreSQL stations table. On a fresh stack, trigger the December 17 demo once. If the run already exists, use the state and clear commands to inspect and repeat it:

```sh
docker compose exec -T airflow airflow dags trigger ingest_reference_data --logical-date 2006-12-17T00:00:00Z --run-id demo-stations
docker compose exec -T airflow airflow dags state ingest_reference_data demo-stations
# Once the run succeeds, rerun its task:
docker compose exec -T airflow airflow tasks clear ingest_reference_data --start-date 2006-12-17 --end-date 2006-12-17 --yes
```

In MinIO, open `lake/raw/reference/stations/snapshot_date=2006-12-17/stations.parquet`. A rerun reads the table's current contents and replaces the same key. Each successful task emits the stations asset with the snapshot key, UTC date and row count. The daily `cleanup_task_logs` DAG removes task logs for runs that finished at least seven days ago.

## Milestone 4 acceptance test

With local MinIO credentials exported as in Milestone 1, run:

```sh
uv run --no-project --with boto3 --with duckdb python -m unittest discover -s tests -p test_milestone4.py -v
```

The test uses a disposable Compose project. It adds a station only to its isolated PostgreSQL instance, clears the completed Airflow task, and checks the replacement Parquet file, MinIO versions and asset events.

## Build the daily weather report (Milestone 5)

```sh
docker compose up --build -d --wait airflow
docker compose exec -T airflow airflow dags trigger transform_weather --run-id demo-weather
docker compose exec -T airflow airflow dags state transform_weather demo-weather
```

Use a new run ID for each manual invocation. The DAG also runs hourly and when a successful station snapshot emits its asset. For a short demo, wait for the raw sink to commit the last reading before triggering the report. If the first station snapshot is pending, Airflow skips that build and tries again on its next trigger.

Read `marts/mart_daily_weather.parquet` from the MinIO lake bucket. The local DuckDB copy is `/opt/airflow/weather.duckdb` in the Airflow volume. Each build reads the latest station snapshot and deduplicates raw arrivals by event ID, keeping the earliest ingestion. Each station gets a report for every UTC day with a five-minute slot inside the configured replay window, including days with no arrivals. The report gives observed and missing slots separately for temperature and precipitation. A valid zero contributes to the result; an entirely missing measure yields null.

The DAG builds and tests a temporary DuckDB database before publishing the report. A failed dbt check leaves the previous report available. Update Airflow and the mock sensor together after changing `START_DATE` or `END_DATE` in `.env` so they share the same window.

## Milestone 5 acceptance test

With the local MinIO credentials exported as in Milestone 1:

```sh
uv run --no-project --with boto3 --with duckdb python -m unittest discover -s tests -p test_milestone5.py -v
```

The isolated test uses the December 17 NOAA source rows to calculate expected daily statistics. It also exercises duplicate delivery, partial-day coverage, a rebuild after removing the DuckDB file, and failure on negative precipitation.

## Live weather dashboard (Milestone 6)

```sh
docker compose up --build -d --wait grafana
docker compose port grafana 3000
```

Open `/d/weather-live` on the reported loopback address. The default Grafana port is 3000; set `GRAFANA_PORT` in `.env` to change it. Viewer access is enabled locally. The dashboard polls every five seconds. Its measurement charts use UTC event timestamps and select the last hour ending at the latest available reading. The arrival-rate panel shows each wall-clock second in the last hour. Use the Milestone 2 replay controls to step a reading through the live stack.

ClickHouse consumes `weather.observations.v1` in its own Kafka group. The arrival table tracks Kafka partition and offset. The measurement view deduplicates on station and event time at query time, preserving the earliest ingestion, including while background merges are pending. The rolling temperature mean covers the preceding 60 minutes, excluding the lower endpoint and ignoring null temperatures.

### Temperature alert

The default week has 2,016 measured temperatures ranging from −4.6 to 12.8 °C, with a median of 4.9 °C. Counting each uninterrupted streak of at least six out-of-band five-minute observations once gives:

| Lower limit | Upper limit | Episodes |
|---:|---:|---:|
| −5 °C | 15 °C | 0 |
| 0 °C | 15 °C | 3 |
| **0 °C** | **12 °C** | **5** |

The selected 0–12 °C band gives the demo both cold and warm excursions. Its endpoints are in band. A null, an in-band measurement, or a missing five-minute slot breaks the streak. Grafana evaluates the latest streak per station every ten seconds. A fast replay can start and finish an episode between evaluations; `weather.alert_slots` retains the event-time history for checking those episodes.

To change the band for a drill, run the following command, then restore the upper limit to 12 using the same statement. The alert reevaluates existing observations against the new band.

```sh
docker compose exec -T clickhouse clickhouse-client --query \
  "ALTER TABLE weather.temperature_band UPDATE upper_c=10 WHERE id=1 SETTINGS mutations_sync=1"
```

### Milestone 6 acceptance test

```sh
python3 -m unittest discover -s tests -p test_milestone6.py -v
```

The test provisions a separate Kafka, ClickHouse and Grafana project. It stops measurement-table merges, sends duplicates and late historical readings, queries the dashboard panels through Grafana, and checks the rule enters and leaves the firing state.


## Milestone 8 browser acceptance test

Run with Docker Compose and Chromium available. The test uses Google Chrome from the system path when installed. For Playwright-managed Chromium, install it first with `uv run --no-project --with playwright playwright install chromium`.

```sh
uv run --no-project --with playwright python -m unittest discover -s tests -p test_milestone8.py -v
```

The browser opens the service interfaces in an isolated Compose project and drives the sensor through its dashboard. The test compares acknowledged observations with Kafka offsets and CLI status, exercises recovery, and checks winter and summer observation times.

## License and data source

The project's original code and documentation use the [MIT License](LICENSE). The weather observations and test samples come from NOAA’s [U.S. Climate Reference Network](https://www.ncei.noaa.gov/products/land-based-station/us-climate-reference-network).
