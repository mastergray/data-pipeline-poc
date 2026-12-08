# Weather data pipeline POC

Replay NOAA station observations through Kafka into live ClickHouse dashboards and daily weather reports built with dbt and DuckDB. The [specification and milestones](docs/spec.md) describe the design. See the [diagram guide](docs/pipeline-diagrams.md) or [diagram PDF](docs/pipeline-diagrams.pdf) for the subsystem flows.

## Development status

The repository contains the project scaffold and Milestone 1 acceptance tests. The Compose file is a placeholder. The component directories follow the planned implementation layout.

## Milestone 1 acceptance tests

From the repository root, run:

```sh
python3 -m unittest discover -s tests -v
```

Before implementation, the suite reports the four missing Compose services. Once Milestone 1 is implemented, copy .env.example to .env, set local passwords, and start the four services with Docker Compose. Wait for startup initialization to finish. Install the AWS CLI for the MinIO checks and supply its credentials in the test shell:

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
