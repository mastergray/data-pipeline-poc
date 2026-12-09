"""Build in a private database and publish only after all dbt tests pass."""

from collections import deque
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

import pendulum
from airflow.sdk import Asset, AssetOrTimeSchedule, CronTriggerTimetable, dag, task


def replay_bounds():
    """Supply dbt with UTC bounds for counting expected five-minute slots."""
    def utc(value):
        """Interpret a timezone-free configured boundary as UTC."""
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return (
            stamp if stamp.tzinfo else stamp.replace(tzinfo=timezone.utc)
        ).astimezone(timezone.utc)

    start = utc(os.environ["START_DATE"])
    if os.environ["END_DATE"]:
        end = utc(os.environ["END_DATE"])
    else:
        # The sensor's open-ended window includes the final timestamp in the source.
        path = Path("/data/CRNS0101-05-2006-IL_Champaign_9_SW.txt")
        with path.open() as stream:
            tail = deque((line for line in stream if line.strip()), maxlen=1)
        if not tail:
            raise ValueError("The station file is empty; specify END_DATE")
        last = tail[0].split()
        end = datetime.strptime(last[1] + last[2], "%Y%m%d%H%M").replace(
            tzinfo=timezone.utc
        ) + timedelta(minutes=5)
    if end <= start:
        raise ValueError("END_DATE must follow START_DATE")
    return {"window_start": start.isoformat(), "window_end": end.isoformat()}


@dag(
    schedule=AssetOrTimeSchedule(
        timetable=CronTriggerTimetable("@hourly", timezone="UTC"),
        assets=[Asset("s3://lake/raw/reference/stations")],
    ),
    start_date=pendulum.datetime(2006, 12, 17, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
)
def transform_weather():
    """Schedule report builds on the hourly clock and on station snapshot updates."""
    @task
    def build():
        """Build and test in temporary storage before publishing the daily mart and local database."""
        import boto3
        from airflow.exceptions import AirflowSkipException

        s3 = boto3.client("s3", endpoint_url=os.environ["MINIO_ENDPOINT"])
        if not s3.list_objects_v2(
            Bucket="lake", Prefix="raw/reference/stations/", MaxKeys=1
        )["KeyCount"]:
            raise AirflowSkipException("Waiting for the first station snapshot")
        home = Path(os.environ["AIRFLOW_HOME"])
        project = "/opt/weather-dbt"
        binaries = Path("/home/airflow/weather-venv/bin")
        # dbt executes the model dependency graph and its data tests in a fresh
        # DuckDB database. check=True stops a failed build before the S3 upload,
        # so readers can still fetch the last successfully published report.
        with TemporaryDirectory(dir=home) as directory:
            work = Path(directory)
            database = work / "weather.duckdb"
            env = dict(
                os.environ,
                WEATHER_DB_PATH=str(database),
                DBT_LOG_PATH=str(work / "logs"),
                DBT_TARGET_PATH=str(work / "target"),
                DBT_SEND_ANONYMOUS_USAGE_STATS="false",
            )
            subprocess.run(
                [
                    binaries / "dbt",
                    "build",
                    "--project-dir",
                    project,
                    "--profiles-dir",
                    project,
                    "--vars",
                    json.dumps(replay_bounds()),
                ],
                env=env,
                check=True,
            )
            export = work / "mart_daily_weather.parquet"
            subprocess.run(
                [
                    binaries / "python",
                    "-c",
                    "import duckdb,sys; db=duckdb.connect(sys.argv[1],read_only=True); "
                    "db.execute('COPY (SELECT * FROM mart_daily_weather ORDER BY station_id,event_date) "
                    "TO ? (FORMAT PARQUET, COMPRESSION ZSTD)', [sys.argv[2]])",
                    database,
                    export,
                ],
                check=True,
            )
            s3.upload_file(str(export), "lake", "marts/mart_daily_weather.parquet")
            database.replace(home / "weather.duckdb")

    build()


transform_weather()
