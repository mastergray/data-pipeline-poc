"""Client for the replay process inside this container."""
import argparse
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from urllib.parse import urlencode

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("status", "pause", "step"):
        commands.add_parser(name)
    commands.add_parser("resume").add_argument("--rate", type=float)
    args = parser.parse_args()
    rate = getattr(args, "rate", None)
    url = "http://127.0.0.1:8100/" + args.command
    if rate is not None:
        url += "?" + urlencode({"rate": rate})
    try:
        with urlopen(Request(url, method="GET" if args.command == "status" else "POST"), timeout=25) as r:
            print(r.read().decode())
    except HTTPError as e:
        print(e.read().decode())
        sys.exit(1)
