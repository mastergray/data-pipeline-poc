"""Drive the local dashboard with Chromium against a disposable sensor and Kafka."""

import json
import os
import re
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
            winter = [
                rows[0].replace("0000", f"{minute:04d}", 1)
                for minute in range(0, 60, 5)
            ]
            source = work / "weather.txt"
            source.write_text(
                "\n".join([rows[1].replace("20061217", "20060717"), *winter]) + "\n"
            )
            # Let Docker allocate loopback ports so independent test runs can coexist.
            web_services = [
                ("Grafana", "grafana", 3000, "GRAFANA_PORT", "/d/weather-live"),
                ("Redpanda Console", "kafka-ui", 8080, "KAFKA_UI_PORT", "/"),
                ("Airflow", "airflow", 8080, "AIRFLOW_UI_PORT", "/"),
                ("MinIO Console", "minio", 9001, "MINIO_CONSOLE_PORT", "/"),
                ("ClickHouse", "clickhouse", 8123, "CLICKHOUSE_HTTP_PORT", "/play"),
                ("Gateway API", "gateway", 8000, "GATEWAY_PORT", "/docs"),
            ]
            web_ports = "".join(
                f'  {service}:\n    ports: !override ["127.0.0.1::{port}"]\n'
                for _, service, port, _, _ in web_services
            )
            override = work / "compose.yml"
            override.write_text(f"""
services:
  kafka:
    ports: !reset []
  postgres:
    ports: !override ["127.0.0.1::5432"]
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
{web_ports}""")
            env = dict(
                os.environ,
                COMPOSE_PROJECT_NAME="dashboard-test-" + uuid4().hex[:10],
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
                    timeout=300,
                )
                self.assertEqual(r.returncode, 0, r.stderr[-2000:])
                return r.stdout.strip()

            def status():
                return json.loads(
                    compose(
                        "exec", "-T", "mock-sensor", "python", "control.py", "status"
                    )
                )

            def count():
                output = compose(
                    "exec",
                    "-T",
                    "kafka",
                    "/opt/kafka/bin/kafka-get-offsets.sh",
                    "--bootstrap-server",
                    "localhost:9092",
                    "--topic",
                    "weather.observations.v1",
                )
                return sum(int(line.rsplit(":", 1)[1]) for line in output.splitlines())

            try:
                compose(
                    "up",
                    "-d",
                    "--build",
                    "--wait",
                    "mock-sensor",
                    "grafana",
                    "airflow",
                    "kafka-ui",
                )
                destinations = {}
                for title, service, port, variable, path in web_services:
                    address = compose("port", service, str(port))
                    env[variable] = address.rsplit(":", 1)[1]
                    destinations[title] = "http://" + address + path
                env["POSTGRES_PORT"] = compose("port", "postgres", "5432").rsplit(
                    ":", 1
                )[1]
                compose("up", "-d", "--build", "--wait", "--no-deps", "dashboard")
                base = "http://" + compose("port", "dashboard", "8080")
                with sync_playwright() as pw:
                    browser = pw.chromium.launch(
                        executable_path=shutil.which("google-chrome")
                    )
                    page = browser.new_page(timezone_id="America/Chicago")
                    page.goto(base)
                    self.assertEqual(page.locator("iframe").count(), 0)
                    for title, url in destinations.items():
                        link = page.get_by_role("link", name=title, exact=True)
                        expect(link).to_have_attribute("href", url)
                        self.assertTrue(page.request.get(url).ok, title)
                    page.get_by_role("button", name="Single view").click()
                    picker = page.get_by_label("Service", exact=True)
                    expect(page.locator("iframe")).to_have_count(1)
                    expect(page.locator("iframe")).to_have_attribute("title", "Replay controller")
                    for width, height in [(1280, 720), (375, 667), (812, 375)]:
                        page.set_viewport_size({"width": width, "height": height})
                        frame = page.locator("iframe").bounding_box()
                        self.assertGreater(frame["height"], height / 2)
                        self.assertLessEqual(frame["y"] + frame["height"], height + 1)
                        self.assertLessEqual(page.evaluate("document.documentElement.scrollHeight"), height + 1)
                        page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
                        self.assertEqual(page.evaluate("window.scrollY"), 0)
                        expect(picker).to_be_in_viewport()
                    page.set_viewport_size({"width": 1280, "height": 720})
                    picker.select_option(label="Grafana")
                    expect(page.locator("iframe")).to_have_count(1)
                    expect(page.frame_locator("iframe").locator("body")).to_contain_text(
                        "Latest air temperature", timeout=30000
                    )
                    with page.expect_popup() as launched:
                        picker.select_option(label="MinIO Console")
                    console = launched.value
                    expect(console).to_have_url(re.compile("^" + re.escape(destinations["MinIO Console"])))
                    expect(page).to_have_url(base + "/")
                    expect(page.locator("iframe")).to_have_count(0)
                    expect(picker).to_have_value("MinIO Console")
                    console.close()
                    page.reload()
                    reopen = page.get_by_role("link", name="Open MinIO Console in a new window")
                    expect(reopen).to_be_visible()
                    self.assertEqual(len(page.context.pages), 1)
                    with page.expect_popup() as reopened:
                        reopen.click()
                    expect(reopened.value).to_have_url(re.compile("^" + re.escape(destinations["MinIO Console"])))
                    reopened.value.close()
                    page.get_by_role("button", name="View all", exact=True).click()
                    expect(page.locator("iframe")).to_have_count(6)
                    for title, marker in (
                        ("Replay controller", "Next observation"),
                        ("Grafana", "Latest air temperature"),
                        ("Redpanda Console", "Overview"),
                        ("Airflow", "Sign in"),
                        ("ClickHouse", "Run"),
                        ("Gateway API", "/readings"),
                    ):
                        panel = page.frame_locator(f'iframe[title="{title}"]')
                        expect(panel.locator("body")).to_contain_text(
                            marker, timeout=30000
                        )
                    minio = page.locator("article").filter(
                        has=page.get_by_role("heading", name="MinIO Console")
                    )
                    expect(
                        minio.get_by_role("link", name="Open in new tab")
                    ).to_have_attribute("href", destinations["MinIO Console"])
                    page.get_by_role("button", name="Links", exact=True).click()
                    expect(page.locator("iframe")).to_have_count(0)
                    page.goto(base + "/replay")
                    expect(page.locator("body")).to_contain_text("America/Chicago")
                    expect(page.locator("body")).to_contain_text("Jul 16, 2006")
                    expect(page.locator("body")).to_contain_text("7:05 PM CDT")
                    page.get_by_label("Window start (UTC)").fill("2006-12-17T00:05")
                    page.get_by_label("Speed").fill("0.5")
                    page.get_by_role("button", name="Start new replay").click()
                    expect(page.locator("[data-state]")).to_have_text("Running")
                    first_key = status()["replay_key"]
                    page.goto(base)
                    page.get_by_role("button", name="View all", exact=True).click()
                    expect(
                        page.frame_locator('iframe[title="Replay controller"]').locator(
                            "[data-state]"
                        )
                    ).to_have_text("Running")
                    page.get_by_role("button", name="Links", exact=True).click()
                    expect(page.locator("iframe")).to_have_count(0)
                    page.goto(base + "/replay")
                    page.reload()
                    expect(page.locator("[data-state]")).to_have_text("Running")
                    time.sleep(2.2)
                    page.get_by_role("button", name="Stop", exact=True).click()
                    expect(page.locator("[data-state]")).to_have_text("Stopped")
                    stopped = count()
                    self.assertGreaterEqual(stopped, 2)
                    time.sleep(2.2)
                    self.assertEqual(count(), stopped)
                    next_time = status()["next_event_time"]
                    expect(page.locator("[data-next]")).to_contain_text(next_time)
                    expect(page.locator("body")).to_contain_text("Dec 16, 2006")
                    page.get_by_role("button", name="Step", exact=True).click()
                    expect(page.locator("[data-last]")).to_contain_text(next_time)
                    self.assertEqual(count(), stopped + 1)
                    resume_at = status()["next_event_time"]
                    compose("restart", "mock-sensor")
                    self.assertEqual(status()["next_event_time"], resume_at)
                    source.write_text(source.read_text().replace("11.5", "bad"))
                    page.get_by_role("button", name="Step", exact=True).click()
                    expect(page.get_by_role("alert")).to_contain_text("422")
                    self.assertEqual(status()["next_event_time"], resume_at)
                    source.write_text(source.read_text().replace("bad", "11.5"))
                    page.get_by_label("Speed").fill("60")
                    page.get_by_role("button", name="Resume", exact=True).click()
                    expect(page.locator("[data-state]")).to_have_text("Complete")
                    self.assertEqual(count(), 11)
                    self.assertEqual(status()["replay_key"], first_key)
                    page.get_by_label("Speed").fill("0.2")
                    page.get_by_role("button", name="Start new replay").click()
                    expect(page.locator("[data-last]")).to_contain_text("6:05 PM CST")
                    page.get_by_role("button", name="Stop", exact=True).click()
                    self.assertNotEqual(status()["replay_key"], first_key)
                    utc = browser.new_page(timezone_id="UTC")
                    utc.goto(base + "/replay")
                    expect(utc.locator("[data-last]")).to_contain_text("Dec 17, 2006")
                    expect(utc.locator("[data-last]")).to_contain_text("12:05 AM UTC")
                    browser.close()
            finally:
                compose("down", "-v", "--remove-orphans", "--rmi", "local")
