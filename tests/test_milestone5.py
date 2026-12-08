"""Build the daily mart in an isolated stack and compare it with the NOAA text."""

import gzip
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
KEY = "marts/mart_daily_weather.parquet"


class DailyWeather(unittest.TestCase):
    def test_source_parity_rebuild_and_rejected_publication(self):
        import boto3
        import duckdb

        self.assertTrue(
            (ROOT / "dbt/dbt_project.yml").is_file(), "Missing weather dbt project"
        )
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            override = work / "compose.yml"
            override.write_text("""
services:
  postgres:
    ports: !reset []
  minio:
    ports: !override ["127.0.0.1::9000"]
  airflow:
    ports: !reset []
    environment:
      START_DATE: "2006-12-16T23:54:00Z"
      END_DATE: "2006-12-18T00:10:00Z"
""")
            env = dict(
                os.environ,
                COMPOSE_PROJECT_NAME="mart-test-" + uuid4().hex[:10],
                COMPOSE_FILE=os.pathsep.join(
                    map(str, [ROOT / "docker-compose.yml", override])
                ),
            )

            def compose(*args):
                r = subprocess.run(
                    ["docker", "compose", *args],
                    cwd=ROOT,
                    env=env,
                    text=True,
                    capture_output=True,
                    timeout=600,
                )
                self.assertEqual(r.returncode, 0, r.stderr[-2500:] or r.stdout[-2500:])
                return r.stdout.strip()

            def cli(*args):
                return compose("exec", "-T", "airflow", "airflow", *args)

            def finish(run, expected):
                deadline = time.monotonic() + 180
                while time.monotonic() < deadline:
                    state = cli("dags", "state", "transform_weather", run).splitlines()[
                        -1
                    ]
                    if state in ("success", "failed"):
                        self.assertEqual(state, expected)
                        return
                    time.sleep(1)
                self.fail(f"Timed out waiting for {run}")

            try:
                compose("up", "--build", "-d", "--wait", "airflow")
                s3 = boto3.client(
                    "s3",
                    endpoint_url="http://" + compose("port", "minio", "9000"),
                    region_name="us-east-1",
                )
                db = duckdb.connect()
                db.execute("""create table raw(station_id varchar, event_id varchar, event_time varchar,
                           ingested_at varchar, air_temperature_c double, precipitation_mm double,
                           kafka_partition int, kafka_offset bigint)""")

                def upload(date, name):
                    path = work / "raw.parquet"
                    db.execute("copy raw to ? (format parquet)", [str(path)])
                    s3.upload_file(
                        str(path),
                        "lake",
                        f"raw/weather_observations/event_date={date}/{name}",
                    )

                readings, temps, rain = [], [], []
                with gzip.open(
                    ROOT / "tests/fixtures/champaign-20061217.txt.gz", "rt"
                ) as source:
                    for offset, line in enumerate(source):
                        f = line.split()
                        temp, mm = (
                            None if float(x) == -9999 else float(x) for x in f[8:10]
                        )
                        stamp = f"2006-12-17T{f[2][:2]}:{f[2][2:]}:00Z"
                        readings.append(
                            (
                                f[0],
                                stamp,
                                stamp,
                                "2026-12-08T00:00:00Z",
                                temp,
                                mm,
                                0,
                                offset,
                            )
                        )
                        if temp is not None:
                            temps.append(temp)
                        if mm is not None:
                            rain.append(mm)
                self.assertEqual(len(readings), 288)
                db.executemany("insert into raw values (?,?,?,?,?,?,?,?)", readings)
                # A later resend with different values must lose to the original.
                row = readings[0]
                db.execute(
                    "insert into raw values (?,?,?,?,?,?,?,?)",
                    [*row[:3], "2026-12-09T00:00:00Z", 999.0, 100.0, 0, 288],
                )
                upload("2006-12-17", "p0-o0.parquet")
                db.execute("delete from raw")
                db.execute(
                    "insert into raw values ('54808','partial','2006-12-18T00:05:00Z',"
                    "'2026-12-08T00:00:00Z',0,null,0,289)"
                )
                upload("2006-12-18", "p0-o289.parquet")
                # Use a real reference asset event to start a rebuild after the raw input arrives.
                deadline = time.monotonic() + 90
                while "transform_weather" not in cli("dags", "list"):
                    self.assertLess(time.monotonic(), deadline)
                cli(
                    "dags",
                    "trigger",
                    "ingest_reference_data",
                    "--run-id",
                    "mart-reference",
                )

                def report():
                    path = work / "mart.parquet"
                    s3.download_file("lake", KEY, str(path))
                    return db.execute(
                        """select station_id, event_date::varchar, expected_slots,
                        temperature_observed, temperature_missing, precipitation_observed,
                        precipitation_missing, mean_temperature_c, min_temperature_c,
                        max_temperature_c, total_precipitation_mm from read_parquet(?) order by 2""",
                        [str(path)],
                    ).fetchall()

                deadline = time.monotonic() + 180
                while time.monotonic() < deadline:
                    asset_run = compose(
                        "exec",
                        "-T",
                        "airflow",
                        "python",
                        "-c",
                        """
import sqlite3
db = sqlite3.connect('file:/opt/airflow/airflow.db?mode=ro', uri=True)
result = db.execute('''
    select r.run_id from dag_run r join dagrun_asset_event link on link.dag_run_id=r.id
    join asset_event e on e.id=link.event_id
    where r.dag_id='transform_weather' and e.source_run_id='mart-reference'
''').fetchone()
print(result[0] if result else '')
""",
                    )
                    if asset_run:
                        finish(asset_run, "success")
                        break
                    time.sleep(1)
                else:
                    self.fail("No transform triggered by the station snapshot asset")
                rows = report()
                self.assertEqual(
                    rows[0],
                    ("54808", "2006-12-16", 1, 0, 1, 0, 1, None, None, None, None),
                )
                self.assertEqual(
                    rows[2], ("54808", "2006-12-18", 2, 1, 1, 0, 2, 0.0, 0.0, 0.0, None)
                )
                self.assertEqual(
                    rows[1][:7],
                    (
                        "54808",
                        "2006-12-17",
                        288,
                        len(temps),
                        288 - len(temps),
                        len(rain),
                        288 - len(rain),
                    ),
                )
                for observed, expected in zip(
                    rows[1][7:],
                    [sum(temps) / len(temps), min(temps), max(temps), sum(rain)],
                ):
                    self.assertAlmostEqual(observed, expected)
                compose(
                    "exec", "-T", "airflow", "rm", "-f", "/opt/airflow/weather.duckdb"
                )
                cli("dags", "trigger", "transform_weather", "--run-id", "rebuild")
                finish("rebuild", "success")
                self.assertEqual(report(), rows)
                previous = s3.head_object(Bucket="lake", Key=KEY)["VersionId"]
                db.execute("delete from raw")
                db.execute(
                    "insert into raw values ('54808','bad','2006-12-18T00:00:00Z',"
                    "'2026-12-08T00:00:00Z',null,-1,0,290)"
                )
                upload("2006-12-18", "p0-o290.parquet")
                cli("dags", "trigger", "transform_weather", "--run-id", "bad-input")
                finish("bad-input", "failed")
                self.assertEqual(
                    s3.head_object(Bucket="lake", Key=KEY)["VersionId"], previous
                )
                self.assertEqual(report(), rows)
            finally:
                compose("down", "-v", "--remove-orphans", "--rmi", "local")
