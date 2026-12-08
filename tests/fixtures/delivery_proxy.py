"""Forward drill traffic and drop a response only after the gateway confirmed delivery."""

from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen


class ForwardReading(BaseHTTPRequestHandler):
    def do_POST(self):
        reading = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if reading["station_id"] == "NULL":
            reading["station_id"] = None  # Represent a JSON null in the text fixture.
        request = Request("http://localhost:8000/readings", data=json.dumps(reading).encode(),
                          headers={"Content-Type": "application/json"})
        try:
            response = urlopen(request, timeout=8)
        except HTTPError as error:
            response = error
        with response:
            body = response.read()
            if response.status == 202 and Path("/fixture/drop-response").exists():
                self.close_connection = True
                return
            self.send_response(response.status)
            self.end_headers()
            self.wfile.write(body)


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 8101), ForwardReading).serve_forever()
