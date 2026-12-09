"""Box-counting station consumer process.

Runs two local listeners in one process:

* TCP  (default 127.0.0.1:9100) -- one connection per 车次, UTF-8 JSON stream;
* HTTP (default 127.0.0.1:9101) -- audit/dispatch query plane:
    GET /health
    GET /diagnostics
    GET /trips                      list trips + terminal codes
    GET /trips/<tripNo>            audit view: every visible box, timings,
                                    conflicts, receipt (incl. failure cause)
    GET /trips/<tripNo>/receipt     terminal receipt (idempotent result)
    GET /inventory[?full=1]         dispatch ledger (changes only on commit)
    GET /events?limit=N             compact in-memory timeline

Every semantic event (including per-box ``box_visible`` with a perf timestamp
and ``trip_committed``) is appended as one JSON line to ``--event-log`` so
visibility ordering/timing can be checked from a real run.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import signal
import socketserver
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Optional
from urllib.parse import parse_qs, urlparse

from .engine import Collector, JsonlSink, Station

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class TcpServer(socketserver.TCPServer):
    """Sequential connection handling.

    The protocol assigns one independent connection to each 车次 and the
    next trip starts only after the previous connection ends ("连接结束后
    下一车另起").  Handling connections one at a time makes the real socket
    run observe the same trip lifecycle ordering as the replay matrix -- in
    particular a complete resend of a committed trip is never interleaved
    with the original trip's finalisation.  The HTTP query plane runs in its
    own threaded server, so audit polling still works while a trip connection
    is open and its boxes arrive.
    """

    allow_reuse_address = True
    request_queue_size = 128

    def __init__(self, addr, handler, station: Station):
        super().__init__(addr, handler)
        self.station = station
        self.conn_counter = itertools.count(1)
        self.counter_lock = threading.Lock()

    def next_conn_id(self) -> str:
        with self.counter_lock:
            return f"tcp-{next(self.conn_counter):05d}"


class TcpHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        srv: TcpServer = self.server  # type: ignore[assignment]
        conn_id = srv.next_conn_id()
        conn = srv.station.open_connection(conn_id)
        try:
            while True:
                data = self.request.recv(65536)
                if not data:
                    break
                conn.feed(data)
        except (ConnectionResetError, BrokenPipeError, OSError):
            pass
        finally:
            conn.close()


def make_http_handler(station: Station) -> type:
    class HttpHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:  # quiet
            return

        def _send_json(self, payload: Any, status: int = 200) -> None:
            body = json.dumps(payload, ensure_ascii=False, indent=None,
                              separators=(",", ":")).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            qs = parse_qs(parsed.query)
            try:
                if path == "/health":
                    self._send_json({"ok": True, "service": "boxstation",
                                     "time": time.time()})
                elif path == "/diagnostics":
                    self._send_json(station.diagnostics())
                elif path == "/trips":
                    self._send_json({"trips": station.list_trips()})
                elif path == "/inventory":
                    full = qs.get("full", ["0"])[0] in ("1", "true", "yes")
                    self._send_json(station.inventory_view(full=full))
                elif path == "/events":
                    try:
                        limit = int(qs.get("limit", ["200"])[0])
                    except ValueError:
                        limit = 200
                    self._send_json({"events": station.timeline[-limit:]})
                elif path.startswith("/trips/"):
                    rest = path[len("/trips/"):]
                    parts = rest.split("/")
                    trip_no = parts[0]
                    if len(parts) == 2 and parts[1] == "receipt":
                        view = station.trip_view(trip_no)
                        if view is None:
                            self._send_json({"error": "unknown trip",
                                             "tripNo": trip_no}, 404)
                        else:
                            self._send_json({"tripNo": trip_no,
                                             "receipt": view["receipt"],
                                             "resendAttempts":
                                                 view["resendAttempts"]})
                        return
                    view = station.trip_view(trip_no)
                    if view is None:
                        self._send_json({"error": "unknown trip",
                                         "tripNo": trip_no}, 404)
                    else:
                        self._send_json(view)
                else:
                    self._send_json({"error": "not found", "path": path}, 404)
            except BrokenPipeError:
                pass
            except Exception as exc:  # pragma: no cover - defensive
                try:
                    self._send_json({"error": f"{type(exc).__name__}: {exc}"},
                                    500)
                except Exception:
                    pass

    return HttpHandler


def wait_for_http(port: int, timeout: float = 30.0,
                  host: str = "127.0.0.1") -> bool:
    import urllib.request
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        try:
            with urllib.request.urlopen(
                    f"http://{host}:{port}/health", timeout=2) as resp:
                if resp.status == 200:
                    return True
        except OSError:
            time.sleep(0.05)
    return False


def build_server(args: argparse.Namespace) -> tuple:
    if args.event_log:
        os.makedirs(os.path.dirname(os.path.abspath(args.event_log)),
                    exist_ok=True)
        sink = JsonlSink(args.event_log)
    else:
        sink = Collector()
    station = Station(sink=sink, name="boxstation")
    tcp_srv = TcpServer((args.host, args.tcp_port), TcpHandler, station)
    http_srv = ThreadingHTTPServer((args.host, args.http_port),
                                   make_http_handler(station))
    return station, tcp_srv, http_srv, sink


def main(argv: Optional[list] = None) -> int:
    ap = argparse.ArgumentParser(description="Box counting station consumer")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--tcp-port", type=int, default=9100)
    ap.add_argument("--http-port", type=int, default=9101)
    ap.add_argument("--event-log",
                    default=os.path.join(ROOT, "artifacts", "server-events.jsonl"))
    args = ap.parse_args(argv)

    station, tcp_srv, http_srv, sink = build_server(args)
    tcp_thread = threading.Thread(target=tcp_srv.serve_forever,
                                  name="tcp", daemon=True)
    http_thread = threading.Thread(target=http_srv.serve_forever,
                                   name="http", daemon=True)
    tcp_thread.start()
    http_thread.start()
    print(f"boxstation listening tcp={args.host}:{tcp_srv.server_address[1]} "
          f"http={args.host}:{http_srv.server_address[1]} "
          f"event_log={args.event_log}", flush=True)

    stop = threading.Event()

    def _shutdown(signum, frame):  # noqa: ANN001
        stop.set()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    stop.wait()

    print("boxstation shutting down", flush=True)
    tcp_srv.shutdown()
    http_srv.shutdown()
    tcp_srv.server_close()
    http_srv.server_close()
    if isinstance(sink, JsonlSink):
        sink.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
