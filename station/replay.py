"""Synthetic replay client.

Connects to the counting-station TCP port once per trip connection and sends
each connection's byte stream under a chosen chunking shape:

* ``whole``    -- one ``sendall`` per connection;
* ``byte``     -- one byte per write (strict byte-at-a-time arrival pattern);
* ``burst``    -- fixed-size bursts (default 16 KiB);
* ``chunk:N``  -- arbitrary fixed chunk size.

The same function is used by the end-to-end verification and the benchmark so
that timing/RSS numbers come from real socket runs.
"""

from __future__ import annotations

import argparse
import glob
import os
import socket
import time
from typing import Dict, List, Optional, Sequence

from .scenarios import build_large, build_short, encode_conn


def iter_chunks(data: bytes, mode: str, burst: int = 16 * 1024):
    if mode == "whole":
        yield data
    elif mode == "byte":
        for i in range(len(data)):
            yield data[i:i + 1]
    elif mode == "burst":
        for i in range(0, len(data), burst):
            yield data[i:i + burst]
    elif mode.startswith("chunk:"):
        size = int(mode.split(":", 1)[1])
        for i in range(0, len(data), size):
            yield data[i:i + size]
    else:
        raise ValueError(f"unknown mode {mode!r}")


def send_connection(host: str, port: int, data: bytes, mode: str,
                    burst: int = 16 * 1024, tcp_nodelay: bool = True,
                    stats: Optional[Dict[str, int]] = None) -> Dict[str, int]:
    """Open one independent connection, stream ``data``, close it."""
    sent_chunks = 0
    sent_bytes = 0
    t0 = time.perf_counter()
    with socket.create_connection((host, port), timeout=120) as sock:
        if tcp_nodelay:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if mode == "byte":
            # Literal one-byte writes with a reused buffer (avoids allocating
            # millions of 1-byte bytes objects at 24k-box scale).
            one = bytearray(1)
            for b in data:
                one[0] = b
                sock.sendall(one)
            sent_chunks = len(data)
            sent_bytes = len(data)
        else:
            for chunk in iter_chunks(data, mode, burst):
                sock.sendall(chunk)
                sent_chunks += 1
                sent_bytes += len(chunk)
        try:
            sock.shutdown(socket.SHUT_WR)
        except OSError:
            pass
    elapsed = time.perf_counter() - t0
    if stats is not None:
        stats["chunks"] = stats.get("chunks", 0) + sent_chunks
        stats["bytes"] = stats.get("bytes", 0) + sent_bytes
        stats["connections"] = stats.get("connections", 0) + 1
        stats["sendSeconds"] = stats.get("sendSeconds", 0.0) + elapsed
    return {"chunks": sent_chunks, "bytes": sent_bytes,
            "sendSeconds": elapsed}


def replay_connections(host: str, port: int,
                       connections: Sequence[bytes], mode: str = "whole",
                       burst: int = 16 * 1024) -> Dict[str, Any]:
    stats: Dict[str, Any] = {"chunks": 0, "bytes": 0, "connections": 0,
                             "sendSeconds": 0.0}
    t0 = time.perf_counter()
    per_conn = []
    for data in connections:
        info = send_connection(host, port, data, mode, burst, stats=stats)
        per_conn.append(info)
    stats["wallSeconds"] = time.perf_counter() - t0
    stats["perConnection"] = per_conn
    return stats


def connections_for_scenario(scenario: str, encoding: str = "utf8") -> List[bytes]:
    if scenario == "short":
        specs = build_short()
    elif scenario == "large":
        specs = build_large()
    else:
        raise ValueError(scenario)
    return [encode_conn(spec, encoding) for spec in specs]


def connections_from_fixture_dir(fixture_dir: str) -> List[bytes]:
    files = sorted(glob.glob(os.path.join(fixture_dir, "conn_*.jsonl")))
    if not files:
        files = sorted(glob.glob(os.path.join(fixture_dir, "*.jsonl")))
    return [open(p, "rb").read() for p in files]


def main() -> int:
    ap = argparse.ArgumentParser(description="Replay synthetic counting streams")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--scenario", choices=["short", "large"], default="short")
    ap.add_argument("--encoding", choices=["utf8", "ascii"], default="utf8")
    ap.add_argument("--mode", default="whole",
                    help="whole | byte | burst | chunk:N")
    ap.add_argument("--burst", type=int, default=16 * 1024)
    ap.add_argument("--fixture-dir", default=None,
                    help="replay *.jsonl files from a directory instead")
    args = ap.parse_args()

    if args.fixture_dir:
        conns = connections_from_fixture_dir(args.fixture_dir)
    else:
        conns = connections_for_scenario(args.scenario, args.encoding)
    stats = replay_connections(args.host, args.port, conns, args.mode,
                               args.burst)
    print(f"replayed {stats['connections']} connections, "
          f"{stats['bytes']} bytes in {stats['chunks']} write chunks, "
          f"client wall {stats['wallSeconds']:.3f}s (mode={args.mode})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
