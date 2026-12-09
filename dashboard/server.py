"""Loopback dashboard with a same-origin adapter for the Compose replay controls."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

ROOT = Path(__file__).parent
FILES = {
    "/": ("index.html", "text/html"),
    "/replay": ("replay.html", "text/html"),
    "/ui.css": ("ui.css", "text/css"),
    "/dashboard.js": ("dashboard.js", "text/javascript"),
    "/replay.js": ("replay.js", "text/javascript"),
}


class Handler(BaseHTTPRequestHandler):
    """Serve browser assets and relay playback commands to the sensor on the Compose network."""

    # Public Instance Methods

    def reply(self, status, body, mime="application/json"):
        """Return bytes with their media type and disable caching of changing dashboard state."""
        self.send_response(status)
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Frame-Options", "SAMEORIGIN")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        """Serve a page, its public connection settings, or the current sensor status."""
        path = urlsplit(self.path).path
        if path in FILES:
            name, mime = FILES[path]
            self.reply(200, (ROOT / name).read_bytes(), mime)
        elif path == "/config":
            keys = (
                "GRAFANA_PORT",
                "AIRFLOW_UI_PORT",
                "CLICKHOUSE_HTTP_PORT",
                "KAFKA_UI_PORT",
                "MINIO_CONSOLE_PORT",
                "GATEWAY_PORT",
                "POSTGRES_PORT",
                "POSTGRES_DB",
                "POSTGRES_USER",
            )
            self.reply(200, json.dumps({key: os.environ[key] for key in keys}).encode())
        elif path == "/api/status":
            self.forward()
        else:
            self.send_error(404)

    def do_POST(self):
        """Accept same-origin playback commands directed to the local dashboard."""
        # Browser commands must come from this dashboard, including when ports differ.
        host = self.headers.get("Host", "")
        if (
            urlsplit("//" + host).hostname not in {"localhost", "127.0.0.1", "::1"}
            or self.headers.get("Origin") != "http://" + host
        ):
            return self.reply(
                403, b'{"error":"Open the local dashboard to control replay"}'
            )
        if urlsplit(self.path).path not in {
            "/api/start",
            "/api/pause",
            "/api/resume",
            "/api/step",
        }:
            return self.send_error(404)
        self.forward()

    def forward(self):
        """Relay the sensor response, preserving delivery errors so the browser can show the pending row."""
        req = Request(
            "http://mock-sensor:8100" + self.path.removeprefix("/api"),
            method=self.command,
        )
        try:
            with urlopen(req, timeout=20) as r:
                self.reply(r.status, r.read())
        except HTTPError as error:
            with error:
                self.reply(error.code, error.read())
        except (URLError, OSError):
            self.reply(503, b'{"error":"Replay controller unavailable"}')


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
