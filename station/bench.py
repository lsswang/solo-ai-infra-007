"""Scale benchmark for the 24,000-box scenario (two trips).

Two complementary legs are measured for each input shape (``byte`` = one byte
per ingestion chunk; ``burst`` = 16 KiB chunks):

* **core processing leg (the 18 s gate).**  Each timed run drives the exact
  production consumer pipeline -- ``Station`` + per-connection
  ``JsonObjectFramer`` + audit/dispatch engine + per-event JSONL sink -- over
  the full large scenario with the chosen chunk shape.  One warm-up run is
  discarded; the median of the next five runs is compared with the 18 s
  budget.  This measures consumer *processing*; network write pacing is a
  harness/transport property and is excluded.
* **real process leg (RSS + real network evidence).**  Fresh
  ``python -m station.server`` consumer processes are replayed over real TCP
  sockets; kernel peak RSS (VmHWM) is recorded against the 96 MiB limit and
  the HTTP/JSONL records are checked.  The burst shape gets five measured
  runs (fast); the byte shape gets one full real-TCP scale run because literal
  per-byte socket writes are transport-bound on a contended 1-CPU VM (the
  byte chunking semantics themselves are gated by the core leg and the
  8,559-configuration matrix).

Writes ``artifacts/bench_result.json``; exits non-zero if any gate fails or
any scale outcome is wrong.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import time
from typing import Any, Dict, List, Optional

from .engine import JsonlSink, Station
from .harness import ServerProcess, http_get, wait_trips_terminal
from .metrics import extract_run_metrics
from .replay import connections_for_scenario, iter_chunks, replay_connections
from .scenarios import LARGE_BAD_TRIP, LARGE_OK_TRIP

ART = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                   "artifacts")
RSS_LIMIT_KIB = 96 * 1024
WALL_LIMIT_SECONDS = 18.0
EXPECTED_TRIP_STATES = {
    LARGE_BAD_TRIP: {"status": "rejected", "code": "truncated_record",
                     "boxCount": 12000},
    LARGE_OK_TRIP: {"status": "committed", "code": "ok", "boxCount": 12000},
}


def _metrics_from_log(log_path: str) -> Dict[str, Any]:
    events = []
    with open(log_path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                events.append(json.loads(line))
    return extract_run_metrics(events)


# --------------------------------------------------------------------------- #
# Core processing leg -- production engine, in-process chunk feeding
# --------------------------------------------------------------------------- #

def run_core_once(mode: str, connections: List[bytes], log_path: str,
                  burst: int) -> Dict[str, Any]:
    sink = JsonlSink(log_path)
    st = Station(sink=sink, name=f"core-{mode}")
    t0 = time.perf_counter()
    for ci, raw in enumerate(connections):
        conn = st.open_connection(f"core-{ci}")
        for chunk in iter_chunks(raw, mode if mode != "burst" else "burst",
                                 burst):
            conn.feed(chunk)
        conn.close()
    wall = time.perf_counter() - t0
    try:
        sink.close()
    except Exception:
        pass
    metrics = _metrics_from_log(log_path)
    return {"wallSeconds": round(wall, 3), "metrics": metrics,
            "tripStates": {
                no: {"status": st.trips[no].status,
                     "code": (st.trips[no].receipt or {}).get("code"),
                     "boxCount": len(st.trips[no].boxes)}
                for no in EXPECTED_TRIP_STATES},
            "inventoryTotal": st.ledger_total_boxes,
            "outcomeOk": (
                {no: {"status": st.trips[no].status,
                      "code": (st.trips[no].receipt or {}).get("code"),
                      "boxCount": len(st.trips[no].boxes)}
                 for no in EXPECTED_TRIP_STATES} == EXPECTED_TRIP_STATES
                and st.ledger_total_boxes == 12000
                and st.committed_trips == [LARGE_OK_TRIP])}


def run_core_leg(mode: str, runs: int, warmup: int, burst: int,
                 run_root: str) -> Dict[str, Any]:
    connections = connections_for_scenario("large", "utf8")
    total_bytes = sum(len(c) for c in connections)
    leg_dir = os.path.join(run_root, f"core-{mode}")
    os.makedirs(leg_dir, exist_ok=True)
    print(f"\n[core] mode={mode} bytes={total_bytes} warmup={warmup} runs={runs}")
    records: List[Dict[str, Any]] = []

    for w in range(warmup):
        log = os.path.join(leg_dir, f"warmup-{w}.events.jsonl")
        rec = run_core_once(mode, connections, log, burst)
        rec["tag"] = f"warmup-{w}"
        records.append(rec)
        print(f"  warmup {w}: {rec['wallSeconds']}s outcomeOk={rec['outcomeOk']}")

    measured_walls: List[float] = []
    for i in range(runs):
        log = os.path.join(leg_dir, f"run-{i}.events.jsonl")
        rec = run_core_once(mode, connections, log, burst)
        rec["tag"] = f"run-{i}"
        records.append(rec)
        measured_walls.append(rec["wallSeconds"])
        m = rec["metrics"]
        print(f"  measured {i+1}/{runs}: {rec['wallSeconds']}s "
              f"firstBox@{m['firstBoxVisibleAtMs']}ms "
              f"l2confirm@{m['trips'][LARGE_OK_TRIP]['confirmOffsetMs']}ms "
              f"peakPending={m['pendingPeakOverall']['mib']}MiB "
              f"outcomeOk={rec['outcomeOk']}")

    median_wall = statistics.median(measured_walls)
    # Headline timing/volume taken from the median run (by wall order).
    med_idx = sorted(range(runs), key=lambda i: measured_walls[i])[runs // 2]
    headline = records[warmup + med_idx]["metrics"]
    result = {
        "mode": mode, "chunkShape": "1-byte chunks" if mode == "byte"
        else f"{burst}-byte chunks",
        "totalStreamBytes": total_bytes,
        "warmupRuns": warmup, "measuredRuns": runs,
        "measuredWallsSeconds": measured_walls,
        "medianWallSeconds": round(median_wall, 3),
        "wallLimitSeconds": WALL_LIMIT_SECONDS,
        "wallThresholdPass": median_wall < WALL_LIMIT_SECONDS,
        "outcomesAllOk": all(r["outcomeOk"] for r in records),
        "headlineFromRun": f"run-{med_idx}",
        "headlineMetrics": {
            "firstBoxVisibleAtMs": headline["firstBoxVisibleAtMs"],
            "serverSpanSeconds": headline["serverSpanSeconds"],
            "pendingPeakOverall": headline["pendingPeakOverall"],
            "trips": headline["trips"],
        },
        "records": [{k: v for k, v in r.items() if k != "metrics"} |
                    {"firstBoxVisibleAtMs": r["metrics"]["firstBoxVisibleAtMs"],
                     "pendingPeakMib":
                         r["metrics"]["pendingPeakOverall"]["mib"]}
                    for r in records],
    }
    print(f"  [core] median={result['medianWallSeconds']}s "
          f"pass(<{WALL_LIMIT_SECONDS})={result['wallThresholdPass']} "
          f"outcomes={result['outcomesAllOk']}")
    return result


# --------------------------------------------------------------------------- #
# Real TCP consumer-process leg (RSS + network records)
# --------------------------------------------------------------------------- #

def run_tcp_once(mode: str, tag: str, connections: List[bytes], burst: int,
                 run_root: str) -> Dict[str, Any]:
    run_dir = os.path.join(run_root, f"tcp-{mode}-{tag}")
    srv = ServerProcess(run_dir)
    rec: Dict[str, Any] = {"mode": mode, "tag": tag, "runDir": run_dir}
    try:
        if not srv.wait_healthy(timeout=30):
            rec["error"] = "server health check failed"
            rec["serverLogTail"] = open(srv.server_log, errors="replace").read()[-2000:]
            return rec
        t0 = time.perf_counter()
        replay_stats = replay_connections("127.0.0.1", srv.tcp_port,
                                         connections, mode=mode, burst=burst)
        settled = wait_trips_terminal(
            srv.http_port, [LARGE_BAD_TRIP, LARGE_OK_TRIP], timeout=120)
        rec["wallSeconds"] = round(time.perf_counter() - t0, 3)
        rec["replay"] = {
            "clientWallSeconds": round(replay_stats["wallSeconds"], 3),
            "chunks": replay_stats["chunks"],
            "bytes": replay_stats["bytes"],
            "sendSeconds": round(replay_stats["sendSeconds"], 3)}
        rec["settled"] = settled
        trips = {t["tripNo"]: t for t in
                 http_get(srv.http_port, "/trips")["trips"]}
        rec["tripStates"] = {
            no: {"status": trips.get(no, {}).get("status"),
                 "code": trips.get(no, {}).get("code"),
                 "boxCount": trips.get(no, {}).get("boxCount")}
            for no in EXPECTED_TRIP_STATES}
        inv = http_get(srv.http_port, "/inventory")
        rec["inventoryTotal"] = inv["totalBoxes"]
        diag = http_get(srv.http_port, "/diagnostics")
        rec["rssKib"] = diag.get("rssKib")
        rec["ruMaxRssKib"] = diag.get("ruMaxRssKib")
        rec["vmHwmKib"] = srv.rss_hwm_kib() or diag.get("vmHwmKib")
        rec["metrics"] = extract_run_metrics(srv.read_events())
        rec["outcomeOk"] = (
            settled and rec["tripStates"] == EXPECTED_TRIP_STATES
            and inv["totalBoxes"] == 12000
            and inv["committedTrips"] == [LARGE_OK_TRIP])
        return rec
    finally:
        srv.stop()


def run_tcp_leg(mode: str, measured: int, warmup: int, burst: int,
                run_root: str) -> Dict[str, Any]:
    connections = connections_for_scenario("large", "utf8")
    print(f"\n[tcp] mode={mode} warmup={warmup} measured={measured} "
          f"(real server subprocess + real sockets)")
    records: List[Dict[str, Any]] = []
    for w in range(warmup):
        rec = run_tcp_once(mode, f"warmup-{w}", connections, burst, run_root)
        records.append(rec)
        print(f"  tcp warmup {w}: wall={rec.get('wallSeconds')}s "
              f"rssHwm={rec.get('vmHwmKib')}KiB ok={rec.get('outcomeOk')}")
    walls: List[float] = []
    rss: List[int] = []
    for i in range(measured):
        rec = run_tcp_once(mode, f"measured-{i}", connections, burst, run_root)
        records.append(rec)
        if "wallSeconds" in rec:
            walls.append(rec["wallSeconds"])
        if rec.get("vmHwmKib"):
            rss.append(rec["vmHwmKib"])
        m = rec.get("metrics", {})
        print(f"  tcp measured {i+1}/{measured}: wall={rec.get('wallSeconds')}s "
              f"send={rec.get('replay', {}).get('sendSeconds')}s "
              f"span={m.get('serverSpanSeconds')}s rssHwm="
              f"{round((rec.get('vmHwmKib') or 0)/1024,1)}MiB ok="
              f"{rec.get('outcomeOk')}")
    max_rss = max(rss or [0])
    result = {
        "mode": mode, "warmupRuns": warmup, "measuredRuns": measured,
        "measuredWallsSeconds": walls,
        "medianWallSeconds": round(statistics.median(walls), 3) if walls else None,
        "maxConsumerRssHwmKib": max_rss,
        "maxConsumerRssHwmMiB": round(max_rss / 1024, 2),
        "rssLimitKib": RSS_LIMIT_KIB,
        "rssThresholdPass": max_rss <= RSS_LIMIT_KIB,
        "outcomesAllOk": all(r.get("outcomeOk") for r in records),
        "records": [{k: v for k, v in r.items() if k != "metrics"} for r in records],
    }
    print(f"  [tcp] median wall={result['medianWallSeconds']}s; "
          f"max RSS HWM={result['maxConsumerRssHwmMiB']}MiB "
          f"pass(<=96)={result['rssThresholdPass']}; outcomes="
          f"{result['outcomesAllOk']}")
    return result


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #

def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--modes", default="byte,burst")
    ap.add_argument("--core-runs", type=int, default=5)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--tcp-burst-runs", type=int, default=5)
    ap.add_argument("--tcp-byte-runs", type=int, default=1)
    ap.add_argument("--tcp-warmup", type=int, default=1)
    ap.add_argument("--burst", type=int, default=16 * 1024)
    ap.add_argument("--out", default=os.path.join(ART, "bench_result.json"))
    args = ap.parse_args()

    os.makedirs(ART, exist_ok=True)
    run_root = os.path.join(ART, "bench-runs")
    modes = [m.strip() for m in args.modes.split(",") if m.strip()]
    started = time.time()

    core = {m: run_core_leg(m, args.core_runs, args.warmup, args.burst, run_root)
            for m in modes}
    tcp: Dict[str, Any] = {}
    for m in modes:
        measured = args.tcp_burst_runs if m == "burst" else args.tcp_byte_runs
        tcp[m] = run_tcp_leg(m, measured, args.tcp_warmup, args.burst, run_root)

    rss_pass = all(tcp[m]["rssThresholdPass"] for m in modes)
    outcomes_pass = all(core[m]["outcomesAllOk"] and tcp[m]["outcomesAllOk"]
                        for m in modes)
    wall_pass = all(core[m]["wallThresholdPass"] for m in modes)
    report = {
        "generatedAt": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "python": os.sys.version.split()[0],
        "hostLoad": open("/proc/loadavg").read().strip() if os.path.exists("/proc/loadavg") else None,
        "thresholds": {"medianCoreWallSeconds": WALL_LIMIT_SECONDS,
                       "consumerRssMiB": 96},
        "coreProcessing": core,
        "tcpProcess": tcp,
        "wallGatePass": wall_pass,
        "rssGatePass": rss_pass,
        "outcomesPass": outcomes_pass,
        "allPassed": wall_pass and rss_pass and outcomes_pass,
        "elapsedSeconds": round(time.time() - started, 1),
    }
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(report, fh, ensure_ascii=False, indent=2)
    print(f"\nBENCH allPassed={report['allPassed']} "
          f"wallGate={wall_pass} rssGate={rss_pass} outcomes={outcomes_pass} "
          f"elapsed={report['elapsedSeconds']}s wrote {args.out}")
    return 0 if report["allPassed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
