"""Single-writer replay loop. Control requests and deliveries never overlap."""
from datetime import datetime, timezone
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import math
import os
from pathlib import Path
import random
import time
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen


def boundary(text):
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).strftime("%Y%m%d%H%M%S.%f")


def positive(value):
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise ValueError("rate must be finite and positive")
    return number


def probability(name):
    number = float(os.getenv(name, ".005"))
    if not 0 <= number <= 1:
        raise ValueError(f"{name} must be between zero and one")
    return number


class Replay:
    def __init__(self, state_dir=Path("/state")):
        self.source = Path(os.environ["SOURCE_FILE"])
        start = boundary(os.getenv("START_DATE", "2006-12-17"))
        end_text = os.getenv("END_DATE", "2006-12-24")
        end = boundary(end_text) if end_text else None
        if end and end <= start:
            raise ValueError("END_DATE must be later than START_DATE")
        self.start, self.end = start, end
        self.source_version = None
        self.refresh()
        identity = [str(self.source), start, end, os.getenv("REPLAY_ID", "default")]
        self.checkpoint = state_dir / (sha256(json.dumps(identity).encode()).hexdigest() + ".json")
        self.state = {"cursor": 0, "held": [], "ready": []}
        if self.checkpoint.exists():
            self.state = json.loads(self.checkpoint.read_text())
        self.rate = positive(os.getenv("ROWS_PER_SECOND", "60"))
        self.duplicate = probability("DUPLICATE_RATE")
        self.late = probability("LATE_RATE")
        self.paused = os.getenv("START_PAUSED", "true").lower() == "true"
        self.error = None
        self.backoff = 1
        self.due = time.monotonic()
        self.url = os.environ["GATEWAY_URL"].rstrip("/") + "/readings"
        self.prepare()

    def refresh(self):
        version = self.source.stat().st_mtime_ns
        if version != self.source_version:
            rows = []
            with self.source.open() as source:
                for lineno, line in enumerate(source, 1):
                    fields = line.split()
                    stamp = fields[1] + fields[2] + "00.000000"
                    if stamp >= self.start and (not self.end or stamp < self.end):
                        rows.append((lineno, fields))
            self.rows = rows
            self.source_version = version

    def save(self):
        temp = self.checkpoint.with_suffix(".tmp")
        with temp.open("w") as stream:
            json.dump(self.state, stream)
            stream.flush()
            os.fsync(stream.fileno())
        temp.replace(self.checkpoint)

    def prepare(self):
        state = self.state
        while not state["ready"]:
            index = state["cursor"]
            held = state["held"]
            if held and (index >= len(self.rows) or held[0][0] <= index):
                _, row = held.pop(0)
            elif index < len(self.rows):
                row = index
                state["cursor"] += 1
                if random.random() < self.late:
                    held.append([index + random.randint(30, 300), row])
                    held.sort()
                    continue
            else:
                return
            state["ready"].append(row)
            if random.random() < self.duplicate:
                state["ready"].append(row)

    def next_row(self):
        if self.state["ready"]:
            return self.rows[self.state["ready"][0]]
        return None

    def status(self):
        row = self.next_row()
        return {"state": ("paused" if self.paused else "running") if row else "complete",
                "rate": self.rate, "next_event_time": stamp(row[1]) if row else None, "error": self.error}

    def send(self):
        self.refresh()
        row = self.next_row()
        if not row:
            return {"delivered": False, **self.status()}, 409
        lineno, fields = row
        event_time = stamp(fields)
        reading = {"station_id": fields[0], "event_time": event_time,
                   "air_temperature_c": measurement(fields[8]), "precipitation_mm": measurement(fields[9])}
        request = Request(self.url, json.dumps(reading).encode(), {"Content-Type": "application/json"})
        try:
            with urlopen(request, timeout=9) as response:
                code, detail = response.status, response.read().decode()
        except HTTPError as exc:
            code, detail = exc.code, exc.read().decode()
        except (URLError, TimeoutError, ConnectionError) as exc:
            code, detail = 503, str(exc)
        if code != 202:
            self.error = f"{self.source}:{lineno} HTTP {code} {detail}"
            print(self.error, flush=True)
            if code == 422:
                self.paused = True
            self.due = time.monotonic() + self.backoff
            self.backoff = min(30, self.backoff * 2)
            return {"delivered": False, "http_status": code, **self.status()}, code
        self.state["ready"].pop(0)
        self.prepare()
        self.save()
        self.error, self.backoff = None, 1
        return {"delivered": True, "event_time": event_time, **self.status()}, 200


def stamp(fields):
    return datetime.strptime(fields[1] + fields[2], "%Y%m%d%H%M").strftime("%Y-%m-%dT%H:%M:00Z")


def measurement(value):
    try:
        number = float(value)
    except ValueError:
        return value  # Gateway returns the validation error for this source row.
    return None if number == -9999 else number


class Control(BaseHTTPRequestHandler):
    def reply(self, status, body):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def do_GET(self):
        if self.path == "/status":
            self.reply(200, self.server.replay.status())
        else:
            self.send_error(404)

    def do_POST(self):
        replay = self.server.replay
        path = urlsplit(self.path)
        if path.path == "/pause":
            replay.paused = True
        elif path.path == "/resume":
            try:
                replay.rate = positive(parse_qs(path.query).get("rate", [replay.rate])[0])
            except ValueError as exc:
                return self.reply(400, {"error": str(exc)})
            replay.paused = False
            replay.due = time.monotonic()
        elif path.path == "/step":
            if not replay.paused:
                return self.reply(409, {"error": "Pause before stepping"})
            body, code = replay.send()
            return self.reply(code, body)
        else:
            return self.send_error(404)
        self.reply(200, replay.status())

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    replay = Replay()
    replay.save()
    with HTTPServer(("127.0.0.1", 8100), Control) as server:
        server.replay = replay
        while True:
            active = not replay.paused and replay.next_row() is not None
            server.timeout = min(.5, max(0, replay.due - time.monotonic())) if active else .5
            server.handle_request()
            now = time.monotonic()
            if not replay.paused and replay.next_row() and now >= replay.due:
                _, code = replay.send()
                if code == 200:
                    replay.due = now + 1 / replay.rate
