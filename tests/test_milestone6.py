"""Kafka through ClickHouse and the provisioned Grafana queries and alert evaluator."""

import base64
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]


class LiveWeather(unittest.TestCase):
    def test_live_dashboard_and_alert(self):
        with tempfile.TemporaryDirectory() as tmp:
            override = Path(tmp) / "compose.yml"
            override.write_text("""
services:
  kafka:
    ports: !reset []
  clickhouse:
    ports: !reset []
  grafana:
    ports: !override ["127.0.0.1::3000"]
    environment:
      GF_SECURITY_ADMIN_PASSWORD: test-local
""")
            env = dict(
                os.environ,
                COMPOSE_PROJECT_NAME="live-test-" + uuid4().hex[:10],
                COMPOSE_FILE=os.pathsep.join(
                    map(str, [ROOT / "docker-compose.yml", override])
                ),
            )

            def compose(*args, stdin=None):
                result = subprocess.run(
                    ["docker", "compose", *args],
                    cwd=ROOT,
                    env=env,
                    input=stdin,
                    text=True,
                    capture_output=True,
                    timeout=600,
                )
                self.assertEqual(
                    result.returncode, 0, result.stderr[-2000:] or result.stdout[-2000:]
                )
                return result.stdout.strip()

            def sql(query):
                return compose(
                    "exec", "-T", "clickhouse", "clickhouse-client", "--query", query
                )

            def wait(probe, expected):
                deadline = time.monotonic() + 100
                while time.monotonic() < deadline:
                    result = probe()
                    if result == expected:
                        return
                    time.sleep(1)
                self.fail(f"Expected {expected!r}, saw {result!r}")

            def send(samples, station="54808"):
                lines = []
                for minute, temp, rain in samples:
                    dt = datetime(2006, 12, 17, tzinfo=timezone.utc) + timedelta(
                        minutes=minute
                    )
                    stamp = dt.isoformat().replace("+00:00", "Z")
                    reading = dict(
                        station_id=station,
                        event_time=stamp,
                        event_id=hashlib.sha256((station + stamp).encode()).hexdigest(),
                        ingested_at=datetime.now(timezone.utc)
                        .isoformat()
                        .replace("+00:00", "Z"),
                        air_temperature_c=temp,
                        precipitation_mm=rain,
                    )
                    lines.append(station + "\t" + json.dumps(reading))
                compose(
                    "exec",
                    "-T",
                    "kafka",
                    "/opt/kafka/bin/kafka-console-producer.sh",
                    "--bootstrap-server",
                    "localhost:9092",
                    "--topic",
                    "weather.observations.v1",
                    "--property",
                    "parse.key=true",
                    stdin="\n".join(lines) + "\n",
                )

            try:
                compose("up", "--build", "-d", "--wait", "grafana")
                base = "http://" + compose("port", "grafana", "3000")

                def api(path, body=None):
                    headers = {
                        "Authorization": "Basic "
                        + base64.b64encode(b"admin:test-local").decode(),
                        "Content-Type": "application/json",
                    }
                    try:
                        with urlopen(
                            Request(
                                base + path,
                                headers=headers,
                                data=json.dumps(body).encode() if body else None,
                            ),
                            timeout=15,
                        ) as r:
                            return json.load(r)
                    except HTTPError as error:
                        self.fail(f"{path} returned {error.code}: {error.read().decode()}")

                dashboard = api("/api/dashboards/uid/weather-live")["dashboard"]
                self.assertEqual(len(dashboard["panels"]), 4)
                sql("SYSTEM STOP MERGES weather.weather_observations")
                # Five unique out-of-band slots plus one later duplicate.
                send([(m, 11.5, 0.1) for m in range(0, 25, 5)])
                send([(20, 90.0, 5.0)])
                wait(lambda: sql("SELECT count() FROM weather.arrivals FINAL"), "6")
                self.assertEqual(sql("SELECT count() FROM weather.measurements"), "5")
                self.assertAlmostEqual(
                    float(
                        sql("SELECT sum(precipitation_mm) FROM weather.measurements")
                    ),
                    0.5,
                )
                sql(
                    "ALTER TABLE weather.temperature_band UPDATE upper_c=10 WHERE id=1 SETTINGS mutations_sync=1"
                )
                self.assertEqual(
                    sql("SELECT max(outside_streak) FROM weather.alert_slots"), "5"
                )

                def alert_state():
                    rules = api("/api/prometheus/grafana/api/v1/rules")["data"][
                        "groups"
                    ]
                    return next(
                        (
                            r["state"]
                            for g in rules
                            for r in g["rules"]
                            if r["name"] == "Weather temperature band"
                        ),
                        None,
                    )

                wait(alert_state, "inactive")
                send([(25, 11.5, 0.0)])
                wait(alert_state, "firing")
                for panel in dashboard["panels"]:
                    q = dict(panel["targets"][0], datasource=panel["datasource"])
                    result = api(
                        "/api/ds/query",
                        {
                            "from": str(int(time.time() * 1000) - 3600000),
                            "to": str(int(time.time() * 1000)),
                            "queries": [q],
                        },
                    )
                    data = result["results"]["A"]
                    self.assertNotIn("error", data, panel["title"])
                    values = data["frames"][0]["data"]["values"]
                    if panel["id"] == 1:
                        self.assertEqual(values[0], [11.5])
                    elif panel["id"] == 2:
                        self.assertEqual(values[1], [None] * 6 + [11.5] * 6)
                    elif panel["id"] == 3:
                        self.assertEqual(values[1], [None] * 6 + [0.1] * 5 + [0.0])
                    else:
                        self.assertEqual(sum(values[1]), 7)
                send(
                    [
                        (30, None, None),
                        (35, 11.5, 0.0),
                        (55, 11.5, 0.0),
                        (45, 11.5, 0.0),
                        (50, 3.0, 0.0),
                        (65, 1.0, 0.0),
                    ]
                )
                wait(lambda: sql("SELECT count() FROM weather.measurements"), "12")
                self.assertEqual(
                    sql(
                        "SELECT groupArray(outside_streak) FROM (SELECT outside_streak FROM weather.alert_slots ORDER BY event_time)"
                    ),
                    "[1,2,3,4,5,6,0,1,1,0,1,0]",
                )
                wait(alert_state, "inactive")
                self.assertAlmostEqual(
                    float(
                        sql(
                            "SELECT rolling_temperature_c FROM weather.rolling_temperature ORDER BY event_time DESC LIMIT 1"
                        )
                    ),
                    (11.5 * 7 + 3 + 1) / 9,
                )
            finally:
                compose("down", "-v", "--remove-orphans", "--rmi", "local")
