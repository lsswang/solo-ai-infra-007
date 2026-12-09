"""Process/HTTP harness shared by end-to-end verification and benchmark."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Dict, List, Optional

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http_get(port: int, path: str, timeout: float = 10.0) -> Any:
    url = f"http://127.0.0.1:{port}{path}"
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def wait_for(predicate, timeout: float = 60.0, interval: float = 0.05,
             what: str = "condition") -> bool:
    deadline = time.perf_counter() + timeout
    last_err: Optional[Exception] = None
    while time.perf_counter() < deadline:
        try:
            if predicate():
                return True
        except (OSError, urllib.error.URLError, json.JSONDecodeError) as exc:
            last_err = exc
        time.sleep(interval)
    print(f"[harness] timed out waiting for {what}; last error={last_err}")
    return False


class ServerProcess:
    def __init__(self, run_dir: str, tcp_port: Optional[int] = None,
                 http_port: Optional[int] = None,
                 extra_args: Optional[List[str]] = None):
        self.run_dir = run_dir
        os.makedirs(run_dir, exist_ok=True)
        self.tcp_port = tcp_port or free_port()
        self.http_port = http_port or free_port()
        self.event_log = os.path.join(run_dir, "events.jsonl")
        self.server_log = os.path.join(run_dir, "server.log")
        # Fresh timeline per process so a reused run directory never mixes
        # events from an earlier invocation.
        for path in (self.event_log, self.server_log):
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
        env = dict(os.environ)
        env["PYTHONPATH"] = ROOT + os.pathsep + env.get("PYTHONPATH", "")
        log_fh = open(self.server_log, "wb")
        cmd = [sys.executable, "-m", "station.server",
               "--host", "127.0.0.1",
               "--tcp-port", str(self.tcp_port),
               "--http-port", str(self.http_port),
               "--event-log", self.event_log]
        if extra_args:
            cmd.extend(extra_args)
        self.proc = subprocess.Popen(
            cmd, cwd=ROOT, env=env, stdout=log_fh, stderr=subprocess.STDOUT)
        self._log_fh = log_fh

    def wait_healthy(self, timeout: float = 30.0) -> bool:
        return wait_for(
            lambda: http_get(self.http_port, "/health").get("ok") is True,
            timeout=timeout, what="server health")

    def read_events(self) -> List[Dict[str, Any]]:
        if not os.path.exists(self.event_log):
            return []
        events = []
        with open(self.event_log, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    events.append(json.loads(line))
        return events

    def stop(self, timeout: float = 8.0) -> None:
        if self.proc.poll() is not None:
            self._close_log()
            return
        self.proc.terminate()
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=timeout)
        self._close_log()

    def _close_log(self) -> None:
        try:
            self._log_fh.close()
        except Exception:
            pass

    def rss_hwm_kib(self) -> int:
        """Kernel peak resident set (VmHWM) of the consumer process."""
        try:
            with open(f"/proc/{self.proc.pid}/status", "r",
                      encoding="utf-8") as fh:
                for line in fh:
                    if line.startswith("VmHWM:"):
                        return int(line.split()[1])
        except OSError:
            pass
        return 0


def wait_trips_terminal(http_port: int, trip_nos: List[str],
                        timeout: float = 60.0,
                        extra: Optional[Callable[[], bool]] = None
                        ) -> bool:
    def ready() -> bool:
        trips = {t["tripNo"]: t for t in http_get(http_port, "/trips")["trips"]}
        for no in trip_nos:
            t = trips.get(no)
            if t is None or t["status"] == "open":
                return False
        if extra is not None and not extra():
            return False
        return True
    return wait_for(ready, timeout=timeout, what=f"trips {trip_nos} terminal")
