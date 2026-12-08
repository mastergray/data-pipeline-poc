"""Drive the local dashboard with Chromium against a disposable sensor and Kafka."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import unittest
from uuid import uuid4

from playwright.sync_api import expect, sync_playwright

ROOT = Path(__file__).resolve().parents[1]


class DashboardAcceptance(unittest.TestCase):
    def test_browser_controls_and_views(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            rows = (ROOT / "tests/fixtures/champaign.txt").read_text().splitlines()
            # Summer fixture tests the historical daylight-saving offset in the browser.
            winter = [rows[0].replace("0000", f"{minute:04d}", 1) for minute in range(0, 60, 5)]
            source = work / "weather.txt"
            source.write_text("\n".join([rows[1].replace("20061217", "20060717"), *winter])+"\n")
            override = work / "compose.yml"
            override.write_text(f"""
services:
  kafka:
    ports: !reset []
  gateway:
    ports: !override ["127.0.0.1::8000"]
  mock-sensor:
    volumes: ["{tmp}:/fixture:ro"]
    environment:
      SOURCE_FILE: /fixture/weather.txt
      START_DATE: "2006-07-17"
      END_DATE: "2006-12-18"
      START_PAUSED: "true"
      DUPLICATE_RATE: "0"
      LATE_RATE: "0"
  dashboard:
    ports: !override ["127.0.0.1::8080"]
""")
            env = dict(os.environ, COMPOSE_PROJECT_NAME="dashboard-test-"+uuid4().hex[:10],
                       COMPOSE_FILE=os.pathsep.join(map(str, [ROOT/"docker-compose.yml", override])),
                       GRAFANA_PORT="19321")
            def compose(*args):
                r = subprocess.run(["docker","compose",*args], cwd=ROOT, env=env,
                                   text=True, capture_output=True, timeout=300)
                self.assertEqual(r.returncode, 0, r.stderr[-2000:])
                return r.stdout.strip()

            def status():
                return json.loads(compose("exec","-T","mock-sensor","python","control.py","status"))

            def count():
                output = compose("exec","-T","kafka","/opt/kafka/bin/kafka-get-offsets.sh",
                                 "--bootstrap-server","localhost:9092","--topic","weather.observations.v1")
                return sum(int(line.rsplit(":",1)[1]) for line in output.splitlines())

            try:
                compose("up","-d","--build","--wait","dashboard")
                base = "http://"+compose("port","dashboard","8080")
                with sync_playwright() as pw:
                    browser = pw.chromium.launch(executable_path=shutil.which("google-chrome"))
                    page = browser.new_page(timezone_id="America/Chicago")
                    page.goto(base)
                    self.assertEqual(page.locator("iframe").count(),0)
                    grafana = page.get_by_role("link",name="Grafana",exact=True)
                    expect(grafana).to_have_attribute("href",base.rsplit(":",1)[0]+":19321/d/weather-live")
                    page.get_by_role("button",name="View all",exact=True).click()
                    expect(page.locator('iframe[title="Replay controller"]')).to_have_count(1)
                    self.assertGreaterEqual(page.locator("iframe").count(),4)
                    page.get_by_role("button",name="Links",exact=True).click()
                    expect(page.locator("iframe")).to_have_count(0)
                    page.goto(base+"/replay")
                    expect(page.locator("body")).to_contain_text("America/Chicago")
                    expect(page.locator("body")).to_contain_text("Jul 16, 2006")
                    expect(page.locator("body")).to_contain_text("7:05 PM CDT")
                    page.get_by_label("Window start (UTC)").fill("2006-12-17T00:05")
                    page.get_by_label("Speed").fill("0.5")
                    page.get_by_role("button",name="Start new replay").click()
                    expect(page.locator("[data-state]")).to_have_text("Running")
                    page.reload()
                    expect(page.locator("[data-state]")).to_have_text("Running")
                    time.sleep(2.2)
                    page.get_by_role("button",name="Stop",exact=True).click()
                    expect(page.locator("[data-state]")).to_have_text("Stopped")
                    stopped = count()
                    self.assertGreaterEqual(stopped,2)
                    time.sleep(2.2)
                    self.assertEqual(count(),stopped)
                    next_time = status()["next_event_time"]
                    expect(page.locator("[data-next]")).to_contain_text(next_time)
                    expect(page.locator("body")).to_contain_text("Dec 16, 2006")
                    page.get_by_role("button",name="Step",exact=True).click()
                    expect(page.locator("[data-last]")).to_contain_text(next_time)
                    self.assertEqual(count(),stopped+1)
                    resume_at = status()["next_event_time"]
                    compose("restart","mock-sensor")
                    self.assertEqual(status()["next_event_time"],resume_at)
                    source.write_text(source.read_text().replace("11.5","bad"))
                    page.get_by_role("button",name="Step",exact=True).click()
                    expect(page.get_by_role("alert")).to_contain_text("422")
                    self.assertEqual(status()["next_event_time"],resume_at)
                    source.write_text(source.read_text().replace("bad","11.5"))
                    page.get_by_label("Speed").fill("60")
                    page.get_by_role("button",name="Resume",exact=True).click()
                    expect(page.locator("[data-state]")).to_have_text("Complete")
                    self.assertEqual(count(),11)
                    page.get_by_label("Speed").fill("0.2")
                    page.get_by_role("button",name="Start new replay").click()
                    expect(page.locator("[data-last]")).to_contain_text("6:05 PM CST")
                    page.get_by_role("button",name="Stop",exact=True).click()
                    utc = browser.new_page(timezone_id="UTC")
                    utc.goto(base+"/replay")
                    expect(utc.locator("[data-last]")).to_contain_text("Dec 17, 2006")
                    expect(utc.locator("[data-last]")).to_contain_text("12:05 AM UTC")
                    browser.close()
            finally:
                compose("down","-v","--remove-orphans","--rmi","local")
