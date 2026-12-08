"""Live replay and recovery drill in a disposable Compose project."""
import hashlib
import json
from pathlib import Path
import os
import subprocess
import tempfile
import time
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]


class ReplayAcceptance(unittest.TestCase):
    def test_replay_and_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            fixture = Path(tmp) / "observations.txt"
            rows = (ROOT / "tests/fixtures/champaign.txt").read_text().splitlines()
            # Deliberately malformed sensor measurement, followed by a missing value.
            fixture.write_text("\n".join([*rows[:2], rows[2].replace("11.4", "bad"),
                                           rows[3].replace("11.5", "-9999.0")]) + "\n")
            override = Path(tmp) / "compose.yml"
            override.write_text(f"""
services:
  kafka:
    ports: !reset []
  gateway:
    ports: !override ["127.0.0.1::8000"]
  mock-sensor:
    environment:
      SOURCE_FILE: /fixture/observations.txt
      START_PAUSED: "true"
      DUPLICATE_RATE: "0"
      LATE_RATE: "0"
    volumes:
      - {tmp}:/fixture:ro
""")
            env = dict(os.environ, COMPOSE_PROJECT_NAME="weather-test-" + uuid4().hex[:10],
                       COMPOSE_FILE=os.pathsep.join(map(str, [ROOT / "docker-compose.yml", override])))
            def run(*args, check=True):
                result = subprocess.run(args, cwd=ROOT, env=env, capture_output=True, text=True,
                                        timeout=240)
                if check:
                    self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
                return result
            def compose(*args):
                return run("docker", "compose", *args).stdout.strip()
            def ctl(*args):
                return json.loads(run("./scripts/replayctl", *args).stdout)
            try:
                compose("up", "-d", "--build", "--wait", "mock-sensor")
                self.assertEqual(ctl("status")["next_event_time"], "2006-12-17T00:00:00Z")
                self.assertTrue(ctl("step")["delivered"])
                compose("restart", "mock-sensor")
                compose("up", "-d", "--wait", "mock-sensor")
                self.assertEqual(ctl("status")["next_event_time"], "2006-12-17T00:05:00Z")
                record = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
                                 "--bootstrap-server", "localhost:9092", "--topic", "weather.observations.v1",
                                 "--from-beginning", "--max-messages", "1", "--timeout-ms", "10000",
                                 "--formatter-property", "print.key=true")
                key, payload = record.split("\t", 1)
                event = json.loads(payload)
                self.assertEqual(key, "54808")
                self.assertEqual(event["station_id"], key)
                self.assertEqual(event["event_id"], hashlib.sha256((key + event["event_time"]).encode()).hexdigest())
                self.assertEqual(event["event_time"], "2006-12-17T00:00:00Z")
                self.assertEqual((event["air_temperature_c"], event["precipitation_mm"]), (11.5, 0.0))
                self.assertTrue(event["ingested_at"].endswith("Z"))
                addr = compose("port", "gateway", "8000")
                with self.assertRaises(HTTPError) as bad:
                    urlopen(Request("http://" + addr + "/readings", data=b"{}",
                                    headers={"Content-Type": "application/json"}), timeout=10)
                self.assertEqual(bad.exception.code, 422)
                compose("stop", "kafka")
                failed = run("./scripts/replayctl", "step", check=False)
                self.assertNotEqual(failed.returncode, 0)
                self.assertEqual(json.loads(failed.stdout)["http_status"], 503)
                self.assertEqual(ctl("status")["next_event_time"], "2006-12-17T00:05:00Z")
                compose("up", "-d", "--wait", "kafka")
                ctl("resume", "--rate", "5")
                for _ in range(40):
                    status = ctl("status")
                    if status["state"] == "paused":
                        break
                    time.sleep(0.25)
                self.assertEqual(status["next_event_time"], "2006-12-17T00:10:00Z")
                self.assertIn("422", status["error"])
                fixture.write_text("\n".join([*rows[:3], rows[3].replace("11.5", "-9999.0")]) + "\n")
                self.assertTrue(ctl("step")["delivered"])
                ctl("resume", "--rate", "0.2")
                for _ in range(20):
                    if ctl("status")["state"] == "complete":
                        break
                    time.sleep(.25)
                self.assertEqual(ctl("pause")["state"], "complete")
                records = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
                                  "--bootstrap-server", "localhost:9092", "--topic", "weather.observations.v1",
                                  "--from-beginning", "--max-messages", "4", "--timeout-ms", "10000")
                self.assertIsNone(json.loads(records.splitlines()[-1])["air_temperature_c"])
            finally:
                compose("down", "-v", "--rmi", "local", "--remove-orphans")
