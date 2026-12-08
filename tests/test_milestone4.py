"""Exercise the scheduled DAG and clear its task to rerun the same logical date."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
DAG = "ingest_reference_data"
DATE = "2006-12-17"
KEY = f"raw/reference/stations/snapshot_date={DATE}/stations.parquet"


class ReferenceSnapshot(unittest.TestCase):
    def test_snapshot_and_rerun(self):
        import boto3
        import duckdb

        with tempfile.TemporaryDirectory() as tmp:
            overlay = Path(tmp) / "compose.yml"
            overlay.write_text("""
services:
  postgres:
    ports: !reset []
  minio:
    ports: !override ["127.0.0.1::9000"]
  airflow:
    ports: !reset []
""")
            env = dict(os.environ, COMPOSE_PROJECT_NAME="reference-test-" + uuid4().hex[:10],
                       COMPOSE_FILE=os.pathsep.join(map(str, [ROOT / "docker-compose.yml", overlay])))

            def compose(*args):
                result = subprocess.run(["docker", "compose", *args], cwd=ROOT, env=env,
                                        capture_output=True, text=True, timeout=600)
                self.assertEqual(result.returncode, 0, result.stderr[-3000:] or result.stdout[-3000:])
                return result.stdout.strip()

            def cli(*args):
                return compose("exec", "-T", "airflow", "airflow", *args)

            def wait_for(probe, expected):
                deadline = time.monotonic() + 120
                while time.monotonic() < deadline:
                    actual = probe()
                    if actual == expected:
                        return
                    time.sleep(1)
                self.fail(f"Expected {expected!r}, saw {actual!r}")

            try:
                compose("up", "--build", "-d", "--wait", "airflow")
                client = boto3.client("s3", endpoint_url="http://" + compose("port", "minio", "9000"),
                                      region_name="us-east-1")
                wait_for(lambda: DAG in cli("dags", "list"), True)
                cli("dags", "trigger", DAG, "--logical-date", DATE + "T00:00:00Z",
                    "--run-id", "milestone4")
                def versions():
                    return client.list_object_versions(Bucket="lake", Prefix=KEY).get("Versions", [])
                def rows():
                    contents = client.get_object(Bucket="lake", Key=KEY)["Body"].read()
                    file = Path(tmp) / "stations.parquet"
                    file.write_bytes(contents)
                    return duckdb.sql("""SELECT station_id, name, latitude::DOUBLE,
                                         longitude::DOUBLE, network FROM read_parquet(?) ORDER BY 1""",
                                      params=[str(file)]).fetchall()
                wait_for(lambda: len(versions()), 1)
                first = ("54808", "Champaign 9 SW", 40.0528, -88.3729, "USCRN")
                self.assertEqual(rows(), [first])
                wait_for(lambda: "success" in cli("dags", "state", DAG, "milestone4"), True)
                compose("exec", "-T", "postgres", "sh", "-ec",
                        'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"',
                        "sh", "INSERT INTO stations VALUES ('99999','Test station',40,-88,'fixture')")
                cli("tasks", "clear", DAG, "--start-date", DATE, "--end-date", DATE, "--yes")
                wait_for(lambda: len(versions()), 2)
                wait_for(lambda: "success" in cli("dags", "state", DAG, "milestone4"), True)
                self.assertEqual(rows(), [first, ("99999", "Test station", 40., -88., "fixture")])
                listed = client.list_objects_v2(Bucket="lake", Prefix=KEY.rsplit("/", 1)[0]+"/")
                self.assertEqual([item["Key"] for item in listed["Contents"]], [KEY])
                self.assertEqual(sum(v["IsLatest"] for v in versions()), 1)
                events = compose("exec", "-T", "airflow", "python", "-c", """
import json, sqlite3
db = sqlite3.connect('file:/opt/airflow/airflow.db?mode=ro', uri=True)
rows = db.execute('''
    SELECT asset.uri, asset_event.extra FROM asset_event JOIN asset ON asset.id=asset_event.asset_id
    WHERE source_dag_id='ingest_reference_data' AND source_run_id='milestone4' ORDER BY asset_event.id
''')
print(json.dumps([(uri, json.loads(extra)) for uri, extra in rows]))
""")
                self.assertEqual(json.loads(events), [
                    ["s3://lake/raw/reference/stations", {"key": KEY, "snapshot_date": DATE, "rows": n}]
                    for n in (1, 2)])
            finally:
                compose("down", "-v", "--remove-orphans", "--rmi", "local")
