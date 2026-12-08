"""Read-only acceptance checks against the running Milestone 1 Compose stack."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[1]
SERVICES = {"kafka", "kafka-ui", "minio", "postgres"}
TOPIC = "weather.observations.v1"


def run(*args):
    result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True, timeout=45)
    if result.returncode:
        raise AssertionError(f"{args[0]} failed: {result.stderr.strip() or result.stdout.strip()}")
    return result.stdout.strip()


def compose(*args):
    return run("docker", "compose", *args)


class MilestoneOne(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        missing = SERVICES.difference(compose("config", "--services").splitlines())
        if missing:
            raise AssertionError("Missing Milestone 1 services: " + ", ".join(sorted(missing)))

    def test_services_healthy(self):
        for service in sorted(SERVICES):
            with self.subTest(service=service):
                container = compose("ps", "-q", service)
                self.assertTrue(container, f"{service} is not running")
                self.assertEqual(run("docker", "inspect", "-f",
                                     "{{.State.Health.Status}}", container), "healthy")

    def test_kafka_topic(self):
        description = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
                              "--bootstrap-server", "localhost:9092", "--describe", "--topic", TOPIC)
        self.assertRegex(description, r"PartitionCount:\s*3\b")
        self.assertRegex(description, r"ReplicationFactor:\s*1\b")
        self.assertIn("retention.ms=604800000", description)
        self.assertIn("message.timestamp.type=LogAppendTime", description)

    def test_lake_bucket(self):
        self.assertTrue(shutil.which("aws"), "Install the AWS CLI for the MinIO checks")
        def s3(*args):
            output = run("aws", "--endpoint-url", os.getenv("MINIO_ENDPOINT", "http://localhost:9000"),
                         "--output", "json", "s3api", *args, "--bucket", "lake")
            return json.loads(output or "{}")

        s3("head-bucket")
        self.assertEqual(s3("get-bucket-versioning").get("Status"), "Enabled")
        rules = s3("get-bucket-lifecycle-configuration")["Rules"]
        self.assertTrue(any(rule["Status"] == "Enabled"
                            and rule.get("NoncurrentVersionExpiration", {}).get("NoncurrentDays") == 7
                            and rule.get("Filter", {}) in ({}, {"Prefix": ""})
                            and not rule.get("Prefix") for rule in rules),
                        "Expected a seven-day noncurrent-version rule covering the whole bucket")

    def test_station_seed(self):
        sql = """SELECT count(*) FROM stations
                 WHERE lower(name) LIKE '%champaign%9%sw%'
                   AND station_id IS NOT NULL AND trim(station_id::text) <> ''
                   AND latitude BETWEEN 39 AND 41 AND longitude BETWEEN -90 AND -87
                   AND network IS NOT NULL AND trim(network) <> '';"""
        count = compose("exec", "-T", "postgres", "sh", "-ec",
                        'exec psql -XAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" '
                        '-d "$POSTGRES_DB" -c "$1"', "sh", sql)
        self.assertEqual(count, "1", "Expected one complete Champaign 9 SW station record")
