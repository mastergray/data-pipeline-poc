"""Crash, restart and rewind a real raw sink in an isolated Compose project."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
TOPIC = "weather.observations.v1"


class RawSinkAcceptance(unittest.TestCase):
    def test_partial_write_and_offset_reset(self):
        import boto3
        import duckdb

        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            # Exit after the first real S3 PUT, before the sink can commit offsets.
            (work / "crash.py").write_text("""
import os
from pathlib import Path
import sink
put = sink.write_object
def crash_once(*args):
    put(*args)
    marker = Path('/state/crash-tested')
    if not marker.exists():
        marker.touch()
        os._exit(86)
sink.write_object = crash_once
sink.main()
""")
            override = work / "compose.yml"
            override.write_text(f"""
services:
  kafka:
    ports: !reset []
  minio:
    ports: !override ["127.0.0.1::9000"]
  raw-sink:
    command: ["python", "-c", "exec(open('/fixture/crash.py').read())"]
    environment:
      RAW_BATCH_SIZE: "4"
      RAW_FLUSH_SECONDS: "2"
    volumes: ["{tmp}:/fixture:ro"]
""")
            env = dict(os.environ, COMPOSE_PROJECT_NAME="raw-test-" + uuid4().hex[:10],
                       COMPOSE_FILE=os.pathsep.join(map(str, [ROOT / "docker-compose.yml", override])))
            def compose(*args, stdin=None):
                run = subprocess.run(["docker", "compose", *args], cwd=ROOT, env=env,
                                     capture_output=True, text=True, input=stdin, timeout=300)
                self.assertEqual(run.returncode, 0, run.stderr or run.stdout)
                return run.stdout.strip()

            def eventually(probe, expected):
                deadline = time.monotonic() + 60
                while time.monotonic() < deadline:
                    value = probe()
                    if value == expected:
                        return
                    time.sleep(.5)
                self.fail(f"Expected {expected!r}, saw {value!r}: {compose('logs', '--tail', '15', 'raw-sink')}")

            def event(stamp, temp, number):
                return dict(station_id="54808", event_id=str(number), event_time=stamp,
                            ingested_at="2026-12-08T12:00:00Z", air_temperature_c=temp,
                            precipitation_mm=0.0)
            a = event("2006-12-17T23:55:00Z", None, 1)
            b = event("2006-12-18T00:00:00Z", 0.0, 2)
            c = event("2006-12-18T00:05:00Z", 2.5, 3)
            records = [(0, a), (0, b), (0, a), (1, c)]
            def produce(batch):
                compose("run", "--rm", "--no-deps", "-T", "raw-sink", "python", "-c", """
from confluent_kafka import Producer
import json, sys
p = Producer({'bootstrap.servers':'kafka:29092'})
errors = []
for partition, event in json.load(sys.stdin):
    p.produce('weather.observations.v1', partition=partition, key=event['station_id'],
              value=json.dumps(event), on_delivery=lambda err,msg: errors.append(err) if err else None)
assert not p.flush(10) and not errors
""", stdin=json.dumps(batch))
            def offsets():
                result = compose("run", "--rm", "--no-deps", "-T", "raw-sink", "python", "-c", """
from confluent_kafka import Consumer, TopicPartition
c=Consumer({'bootstrap.servers':'kafka:29092','group.id':'raw-sink'})
print([tp.offset for tp in c.committed([TopicPartition('weather.observations.v1', p) for p in (0,1)], timeout=10)])
c.close()
""")
                return json.loads(result)
            try:
                compose("build", "raw-sink")
                compose("up", "-d", "kafka-init", "minio-init")
                compose("wait", "kafka-init", "minio-init")
                endpoint = "http://" + compose("port", "minio", "9000")
                s3 = boto3.client("s3", region_name="us-east-1", endpoint_url=endpoint,
                                  aws_access_key_id=env["AWS_ACCESS_KEY_ID"],
                                  aws_secret_access_key=env["AWS_SECRET_ACCESS_KEY"])
                def keys():
                    return sorted(o["Key"] for o in s3.list_objects_v2(Bucket="lake").get("Contents", [])
                                  if o["Key"].endswith(".parquet"))
                produce(records)
                compose("up", "-d", "--no-deps", "raw-sink")
                eventually(lambda: len(keys()), 1)
                self.assertTrue(all(offset < 0 for offset in offsets()))
                produce([(0, c)])
                compose("start", "raw-sink")
                eventually(offsets, [4, 1])
                prefix = "raw/weather_observations/event_date="
                expected = sorted(prefix + name for name in [
                    "2006-12-17/p0-o0.parquet", "2006-12-18/p0-o1.parquet",
                    "2006-12-18/p1-o0.parquet", "2006-12-18/p0-o3.parquet"])
                self.assertEqual(keys(), expected)
                def version_counts():
                    counts = {}
                    pages = s3.get_paginator("list_object_versions").paginate(
                        Bucket="lake", Prefix="raw/weather_observations/"
                    )
                    for page in pages:
                        for version in page.get("Versions", []):
                            key = version["Key"]
                            counts[key] = counts.get(key, 0) + 1
                    return counts

                versions_before_rewind = version_counts()
                self.assertEqual(sum(versions_before_rewind.values()), len(expected) + 1)
                compose("stop", "raw-sink")
                compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                        "--bootstrap-server", "localhost:9092", "--group", "raw-sink", "--topic",
                        TOPIC, "--reset-offsets", "--to-earliest", "--execute")
                self.assertEqual(offsets(), [0, 0])
                compose("start", "raw-sink")
                eventually(offsets, [4, 1])
                self.assertEqual(keys(), expected)
                self.assertEqual(version_counts(), {
                    key: count + 1 for key, count in versions_before_rewind.items()
                })
                for key in keys():
                    target = work / key
                    target.parent.mkdir(parents=True, exist_ok=True)
                    s3.download_file("lake", key, str(target))
                rows = duckdb.sql("""
                    SELECT kafka_partition, kafka_offset, station_id, event_id, event_time, ingested_at,
                           air_temperature_c, precipitation_mm, event_date::VARCHAR
                    FROM read_parquet(?, hive_partitioning=true) ORDER BY 1, 2
                """, params=[str(work / "raw/**/*.parquet")]).fetchall()
                wanted = [(p, off, e["station_id"], e["event_id"], e["event_time"], e["ingested_at"],
                           e["air_temperature_c"], e["precipitation_mm"], e["event_time"][:10])
                          for p, off, e in [(0,0,a), (0,1,b), (0,2,a), (0,3,c), (1,0,c)]]
                self.assertEqual(rows, wanted)

                # A rewind into a batch needs its original first offset to rebuild its files.
                compose("stop", "raw-sink")
                compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                        "--bootstrap-server", "localhost:9092", "--group", "raw-sink", "--topic",
                        TOPIC + ":0", "--reset-offsets", "--to-offset", "1", "--execute")
                compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-delete-records.sh",
                        "--bootstrap-server", "localhost:9092", "--offset-json-file", "/dev/stdin",
                        stdin=json.dumps({"partitions": [{"topic": TOPIC, "partition": 0, "offset": 1}],
                                          "version": 1}))
                compose("start", "raw-sink")
                eventually(lambda: "need [0,3)" in compose("logs", "raw-sink"), True)
                self.assertEqual(offsets(), [1, 1])
                self.assertEqual(keys(), expected)
            finally:
                compose("down", "-v", "--rmi", "local", "--remove-orphans")
