"""Single-writer replay loop. Control requests and deliveries never overlap."""
from datetime import datetime, timezone
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, HTTPServer  # Serialize control requests with sends.
import json
import math
import os
from pathlib import Path
import random
import time
from uuid import uuid4
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen


def boundary(text: str) -> str:
    """Build a sortable UTC key for comparison with NOAA date and time columns."""
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).strftime("%Y%m%d%H%M%S.%f")


def positive(value: str | float) -> float:
    """Validate a playback rate in readings per wall-clock second."""
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise ValueError("rate must be finite and positive")
    return number


def probability(name: str) -> float:
    """Read the probability of injecting a fault when scheduling a source row."""
    number = float(os.getenv(name, ".005"))
    if not 0 <= number <= 1:
        raise ValueError(f"{name} must be between zero and one")
    return number


class Replay:
    """Own the source window, pending deliveries and durable progress for one replay."""

    # Constructor
    def __init__(self, state_dir: Path = Path("/state"), new_window: dict[str, str] | None = None) -> None:
        """Restore the active checkpoint or allocate a distinct key for a fresh window."""

        # The mounted station file is the input for every window in this namespace.
        self.source = Path(os.environ["SOURCE_FILE"])
        start = boundary(os.getenv("START_DATE", "2006-12-17"))
        end_text = os.getenv("END_DATE", "2006-12-24")
        end = boundary(end_text) if end_text else None
        if end and end <= start:
            raise ValueError("END_DATE must be later than START_DATE")
        identity = [str(self.source), start, end, os.getenv("REPLAY_ID", "default")]
        key = sha256(json.dumps(identity).encode()).hexdigest()

        # The active file points from the configured replay identity to the selected run.
        self.state_dir = state_dir
        self.active_file = state_dir / (key + ".active")
        self.window = {"start": os.getenv("START_DATE", "2006-12-17"), "end": end_text, "key": key}
        if new_window is not None:
            self.window = {**new_window, "key": uuid4().hex}
        elif self.active_file.exists():
            self.window = json.loads(self.active_file.read_text())
        self.start = boundary(self.window["start"])
        self.end = boundary(self.window["end"]) if self.window["end"] else None
        if self.end and self.end <= self.start:
            raise ValueError("Window end must follow its start")

        # Track file edits so a corrected row can be retried without restarting.
        self.source_version = None
        self.refresh()
        self.checkpoint = state_dir / (self.window["key"] + ".json")
        # cursor points to the next row to schedule. A row behind the cursor can still
        # be awaiting delivery: held stores delayed rows, ready stores pending sends.
        # Saving all three lets a restart reproduce decisions already made.
        self.state = {"cursor": 0, "held": [], "ready": []}
        if self.checkpoint.exists():
            self.state = json.loads(self.checkpoint.read_text())

        # Rate controls real-time delivery; the two probabilities control scheduling faults.
        self.rate = positive(os.getenv("ROWS_PER_SECOND", "60"))
        self.duplicate = probability("DUPLICATE_RATE")
        self.late = probability("LATE_RATE")
        self.paused = os.getenv("START_PAUSED", "true").lower() == "true"
        self.error = None
        # Retry delay is in seconds; due is a deadline on the monotonic clock.
        self.backoff = 1
        self.due = time.monotonic()
        self.url = os.environ["GATEWAY_URL"].rstrip("/") + "/readings"
        self.prepare()

    # Public Instance Methods

    def refresh(self) -> None:
        """Reload rows in the selected window and retain their source line numbers for errors."""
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

    def save(self) -> None:
        """Replace the checkpoint with a complete snapshot of the scheduling queues."""
        temp = self.checkpoint.with_suffix(".tmp")
        with temp.open("w") as stream:
            json.dump(self.state, stream)
            stream.flush()
            os.fsync(stream.fileno())
        temp.replace(self.checkpoint)

    def prepare(self) -> None:
        """Queue the next delivery, releasing delayed rows and scheduling resends as needed."""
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

    def next_row(self) -> tuple[int, list[str]] | None:
        """Peek at the pending source row without consuming it."""
        if self.state["ready"]:
            return self.rows[self.state["ready"][0]]
        return None

    def status(self) -> dict[str, object]:
        """Report the shared CLI and dashboard state without advancing the cursor."""
        row = self.next_row()
        return {"state": ("paused" if self.paused else "running") if row else "complete",
                "rate": self.rate, "window_start": self.window["start"], "window_end": self.window["end"],
                "replay_key": self.window["key"], "last_event_time": self.state.get("last_event_time"),
                "next_event_time": stamp(row[1]) if row else None, "error": self.error}

    def send(self) -> tuple[dict[str, object], int]:
        """Attempt one pending delivery and return its control response and HTTP status."""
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
        # HTTP 202 means Kafka acknowledged this send. Until then, keep the same
        # row ready: losing the HTTP response can mean Kafka already has a copy.
        self.state["last_event_time"] = event_time
        self.state["ready"].pop(0)
        self.prepare()
        self.save()
        self.error, self.backoff = None, 1
        return {"delivered": True, "event_time": event_time, **self.status()}, 200


def stamp(fields: list[str]) -> str:
    """Format the UTC observation time from the source date and minute columns."""
    return datetime.strptime(fields[1] + fields[2], "%Y%m%d%H%M").strftime("%Y-%m-%dT%H:%M:00Z")


def measurement(value: str) -> float | str | None:
    """Convert the missing sentinel to null and pass malformed text to gateway validation."""
    try:
        number = float(value)
    except ValueError:
        return value  # Gateway returns the validation error for this source row.
    return None if number == -9999 else number


class Control(BaseHTTPRequestHandler):
    """Apply CLI and dashboard commands to the replay owned by this HTTP server."""

    # Public Instance Methods

    def reply(self, status, body):
        """Send the replay result as JSON to the control client."""
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def do_GET(self):
        """Expose the pending observation and delivery state for polling clients."""
        if self.path == "/status":
            self.reply(200, self.server.replay.status())
        else:
            self.send_error(404)

    def do_POST(self):
        """Apply one command between sends; a new run gets its own checkpoint."""
        replay = self.server.replay
        path = urlsplit(self.path)
        if path.path == "/start":
            if replay.status()["state"] == "running":
                return self.reply(409, {"error": "Stop playback before starting a new replay"})
            params = parse_qs(path.query, keep_blank_values=True)
            try:
                rate = positive(params.get("rate", [replay.rate])[0])
                window = {key: params[key][0] for key in ("start", "end")}
                fresh = Replay(replay.state_dir, new_window=window)
                if not fresh.next_row():
                    raise ValueError("No observations in this window")
            except (KeyError, ValueError) as exc:
                return self.reply(400, {"error": str(exc)})
            fresh.rate = rate
            fresh.paused = False
            fresh.save()
            temp = fresh.active_file.with_suffix(".pending")
            temp.write_text(json.dumps(fresh.window))
            temp.replace(fresh.active_file)
            self.server.replay = fresh
            return self.reply(200, fresh.status())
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
        """Suppress routine control requests so delivery errors remain visible in sensor logs."""
        pass


if __name__ == "__main__":
    replay = Replay()
    replay.save()
    with HTTPServer(("0.0.0.0", 8100), Control) as server:
        server.replay = replay
        while True:
            replay = server.replay
            active = not replay.paused and replay.next_row() is not None
            server.timeout = min(.5, max(0, replay.due - time.monotonic())) if active else .5
            server.handle_request()
            replay = server.replay
            now = time.monotonic()
            if not replay.paused and replay.next_row() and now >= replay.due:
                _, code = replay.send()
                if code == 200:
                    replay.due = now + 1 / replay.rate
