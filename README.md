# Weather data pipeline POC

Replay NOAA station observations through Kafka into live ClickHouse dashboards and daily weather reports built with dbt and DuckDB. The [specification and milestones](docs/spec.md) describe the design. See the [diagram guide](docs/pipeline-diagrams.md) or [diagram PDF](docs/pipeline-diagrams.pdf) for the subsystem flows.

## Development status

Milestone 1 defines Kafka, Redpanda Console, MinIO and PostgreSQL. Two one-shot Compose jobs provision the Kafka topic and the versioned lake bucket. PostgreSQL loads the station seed on first initialization of its data volume. The MinIO container builds from a pinned community source release.

## Start Milestone 1

Copy `.env.example` to `.env` on first setup and assign both passwords (at least eight characters for MinIO). The published ports bind to loopback. Start the stack from this directory:

```sh
docker compose up --build -d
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
python3 -m unittest discover -s tests -v
```

The checks inspect service health, Kafka topic settings, MinIO bucket configuration, and seeded PostgreSQL station metadata. They read the running stack without starting services or modifying volumes.
