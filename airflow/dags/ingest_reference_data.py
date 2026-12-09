"""Publish the full stations table under the DAG run's stable UTC date."""
from datetime import timedelta, timezone
import os

import pendulum
from airflow.sdk import Asset, dag, get_current_context, task

STATIONS = Asset("s3://lake/raw/reference/stations")


@dag(schedule="@daily", start_date=pendulum.datetime(2006, 12, 17, tz="UTC"),
     catchup=False, max_active_runs=1, is_paused_upon_creation=False)
def ingest_reference_data():
    """Define the daily station snapshot that supplies reference data to the transform."""
    @task(outlets=[STATIONS], retries=3, retry_delay=timedelta(minutes=1))
    def snapshot_stations():
        """Export PostgreSQL station rows to the logical date’s object and attach metadata to the asset event."""
        import boto3
        import psycopg2
        import pyarrow as pa
        import pyarrow.parquet as pq
        from contextlib import closing

        context = get_current_context()
        when = context.get("logical_date") or context["dag_run"].run_after
        date = when.astimezone(timezone.utc).date().isoformat()
        # Re-running the same logical date targets the same snapshot key. The
        # task's asset outlet signals the transform after the snapshot succeeds.
        key = f"raw/reference/stations/snapshot_date={date}/stations.parquet"
        schema = pa.schema([("station_id", pa.string()), ("name", pa.string()),
                            ("latitude", pa.decimal128(7, 4)), ("longitude", pa.decimal128(7, 4)),
                            ("network", pa.string())])
        with closing(psycopg2.connect("")) as connection, connection.cursor() as cursor:
            cursor.execute("SELECT station_id, name, latitude, longitude, network FROM stations ORDER BY station_id")
            rows = [dict(zip(schema.names, row)) for row in cursor]

        data = pa.BufferOutputStream()
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), data, compression="zstd")
        client = boto3.client("s3", endpoint_url=os.environ["MINIO_ENDPOINT"])
        client.put_object(Bucket="lake", Key=key, Body=data.getvalue().to_pybytes())
        context["outlet_events"][STATIONS].extra = {"key": key, "snapshot_date": date, "rows": len(rows)}

    snapshot_stations()


ingest_reference_data()
