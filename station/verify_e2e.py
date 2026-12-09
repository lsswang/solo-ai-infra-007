"""Real-run end-to-end verification.

Spins up the actual ``python -m station.server`` consumer process(es) and
drives them over real TCP + HTTP:

1. **Live visibility probe** -- one connection sends trip identity, then box
   1; the script polls the audit API *before* sending box 2 and asserts the box
   is already visible as pending while the dispatch inventory stays zero.
   This is the exact defect from the brief (complete boxes invisible under
   byte-wise arrival; premature inventory for burst arrivals).
2. **Short suite over TCP, direct UTF-8, whole-block** -- every receipt,
   failure cause, pending-by-trip query, cross-trip box-number isolation,
   resend idempotency and final inventory are checked through HTTP; the
   server JSONL timeline is checked for per-connection order and timing.
3. **Short suite over TCP, escaped ``\\uXXXX``, byte-at-a-time** -- same
   contract plus correct decoding of escaped Chinese box numbers and the
   eight-level description.

Writes ``artifacts/e2e_result.json`` and exits non-zero on any failure.
"""

from __future__ import annotations

import json
import os
import socket
import time
from typing import Any, Dict, List

from .engine import json_depth
from .harness import ServerProcess, http_get, wait_for, wait_trips_terminal
from .replay import connections_for_scenario, replay_connections
from .scenarios import SHORT_EXPECTED, dumps_msg

ART = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                   "artifacts")


class CheckList:
    def __init__(self) -> None:
        self.checks: List[Dict[str, Any]] = []

    def check(self, name: str, ok: bool, detail: Any = None) -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}"
              + (f" -- {detail}" if detail is not None and not ok else ""))
        return bool(ok)

    @property
    def passed(self) -> bool:
        return all(c["ok"] for c in self.checks)


def raw_send(sock: socket.socket, msg: Dict[str, Any], encoding: str = "utf8") -> None:
    sock.sendall(dumps_msg(msg, encoding) + b"\n")


def check_event_timeline(events: List[Dict[str, Any]], chk: CheckList,
                          label: str) -> Dict[str, Any]:
    """Verify ordering/timing invariants from a real server JSONL log."""
    by_conn: Dict[str, List[Dict[str, Any]]] = {}
    for e in events:
        by_conn.setdefault(e.get("conn", "?"), []).append(e)

    order_ok = True
    timing: Dict[str, Any] = {}
    terminal_codes: List[str] = []
    for conn, evs in by_conn.items():
        kinds = [e["ev"] for e in evs]
        if kinds[0] != "connection_open" or kinds[-1] != "connection_closed":
            order_ok = False
        try:
            ti = kinds.index("trip_identity")
        except ValueError:
            order_ok = False
            continue
        box_idx = [i for i, e in enumerate(evs)
                   if e["ev"] == "box_visible" and not e.get("resend")]
        conf_idx = [i for i, e in enumerate(evs)
                    if e["ev"] == "confirm_received" and not e.get("resend")]
        term_idx = [i for i, e in enumerate(evs)
                    if e["ev"] in ("trip_committed", "trip_rejected",
                                   "resend_returned")]
        if box_idx and conf_idx and max(box_idx) > min(conf_idx):
            order_ok = False
        if conf_idx and term_idx and min(conf_idx) > max(term_idx):
            order_ok = False
        # Monotonic perf timestamps within the connection.
        ts = [e["t"] for e in evs]
        if any(b < a for a, b in zip(ts, ts[1:])):
            order_ok = False
        for e in evs:
            if e["ev"] in ("trip_committed", "trip_rejected",
                           "resend_returned"):
                terminal_codes.append(
                    e.get("code") or ("ok" if e["ev"] == "trip_committed"
                                      else e["ev"]))
        trip = next((e.get("trip") for e in evs if e.get("trip")), None)
        first_box = next((e for e in evs if e["ev"] == "box_visible"
                          and not e.get("resend")), None)
        first_data = next((e for e in evs if e["ev"] == "conn_first_data"), None)
        confirm = next((e for e in evs if e["ev"] == "confirm_received"
                        and not e.get("resend")), None)
        if trip and first_box and first_data:
            timing[trip] = {
                "firstBoxVisibleMs": round(
                    (first_box["t"] - first_data["t"]) * 1000, 3),
                "confirmMs": round(
                    (confirm["t"] - first_data["t"]) * 1000, 3)
                if confirm else None,
            }
    chk.check(f"{label}: event order + monotonic timestamps", order_ok,
              f"conns={len(by_conn)} terminal={terminal_codes}")
    return {"terminalCodes": terminal_codes, "timing": timing,
            "eventCount": len(events)}


def live_visibility_probe(chk: CheckList, run_dir: str) -> Dict[str, Any]:
    print("\n== 1) live visibility probe (real TCP + HTTP polling) ==")
    srv = ServerProcess(os.path.join(run_dir, "live"))
    try:
        if not srv.wait_healthy():
            chk.check("live server healthy", False, open(srv.server_log, errors="replace").read()[-2000:])
            return {}
        chk.check("live server healthy", True, f"tcp={srv.tcp_port} http={srv.http_port}")

        trip_no = "E2E-LIVE-VIS"
        t_start = time.perf_counter()
        with socket.create_connection(("127.0.0.1", srv.tcp_port), timeout=10) as sock:
            raw_send(sock, {"kind": "trip", "tripNo": trip_no,
                            "declaredBoxes": 2})
            ident = wait_for(
                lambda: (http_get(srv.http_port, f"/trips/{trip_no}")
                         .get("headerDeclared") == 2),
                timeout=10, what="trip identity visible")
            chk.check("trip identity readable first on connection", ident)

            box1 = {"kind": "box", "tripNo": trip_no, "seq": 1,
                    "boxNo": "LIVE-箱-001",
                    "detail": {"note": "首箱中文说明", "depth":
                               {"l2": {"l3": {"l4": {"l5": {"l6": {"l7": {"l8": "八层"}}}}}}}}}
            raw_send(sock, box1)
            t_send_box1 = time.perf_counter()

            def box1_visible() -> bool:
                v = http_get(srv.http_port, f"/trips/{trip_no}")
                return v.get("boxCount", 0) >= 1 and \
                    v["boxes"][0].get("visibleOffsetMs") is not None

            vis = wait_for(box1_visible, timeout=10, what="box1 audit visible")
            poll_latency_ms = round((time.perf_counter() - t_send_box1) * 1000, 2)
            view1 = http_get(srv.http_port, f"/trips/{trip_no}")
            chk.check("box1 visible in audit BEFORE next chunk", vis,
                      f"pollLatency={poll_latency_ms}ms "
                      f"serverOffset={view1['boxes'][0]['visibleOffsetMs']}ms")
            inv_pending = http_get(srv.http_port, "/inventory")
            chk.check("dispatch inventory stays 0 while box pending",
                      inv_pending["totalBoxes"] == 0, inv_pending)

            raw_send(sock, {"kind": "box", "tripNo": trip_no, "seq": 2,
                            "boxNo": "LIVE-BX-002",
                            "detail": {"weightKg": 6.6}})
            vis2 = wait_for(
                lambda: http_get(srv.http_port, f"/trips/{trip_no}")
                .get("boxCount") >= 2, timeout=10, what="box2 visible")
            chk.check("box2 visible while unconfirmed", vis2)
            chk.check("inventory still 0 with 2 pending boxes",
                      http_get(srv.http_port, "/inventory")["totalBoxes"] == 0)

            raw_send(sock, {"kind": "confirm", "tripNo": trip_no,
                            "declaredBoxes": 2})
            committed = wait_for(
                lambda: http_get(srv.http_port, f"/trips/{trip_no}")
                .get("status") == "committed", timeout=10,
                what="live trip committed")
            view = http_get(srv.http_port, f"/trips/{trip_no}")
            chk.check("commit only after matching confirm", committed,
                      view.get("receipt", {}).get("code"))
            inv = http_get(srv.http_port, "/inventory")
            chk.check("inventory becomes exactly 2 after confirm",
                      inv["totalBoxes"] == 2, inv)
            chk.check("receipt cause is explicit success",
                      view["receipt"]["code"] == "ok"
                      and "入账" in view["receipt"]["cause"])

        events = srv.read_events()
        tl = check_event_timeline(events, chk, "live")
        live_metrics = {
            "pollDetectedBox1Ms": poll_latency_ms,
            "serverFirstBoxOffsetMs": view1["boxes"][0]["visibleOffsetMs"],
            "serverConfirmOffsetMs": view.get("confirmOffsetMs"),
            "serverTerminalOffsetMs": view.get("terminalOffsetMs"),
            "endToEndProbeSeconds": round(time.perf_counter() - t_start, 3),
            **tl,
        }
        return live_metrics
    finally:
        srv.stop()


def assert_short_contract(chk: CheckList, http_port: int, label: str,
                          encoding: str) -> Dict[str, Any]:
    print(f"\n== {label}: short suite over real TCP ({encoding}) ==")
    trip_nos = [k for k, v in SHORT_EXPECTED.items()
                if isinstance(v, dict) and "status" in v]
    ready = wait_trips_terminal(
        http_port, trip_nos, timeout=30,
        extra=lambda: len(http_get(http_port, "/trips/C-SHORT-GOOD")
                          .get("resendAttempts", [])) == 1)
    chk.check(f"{label}: all connections processed (terminal + resend)", ready)

    views: Dict[str, Dict[str, Any]] = {}
    for no in trip_nos:
        v = http_get(http_port, f"/trips/{no}")
        views[no] = v
        exp = SHORT_EXPECTED[no]
        chk.check(f"{label} {no} status={exp['status']}/{exp['code']}",
                  v["status"] == exp["status"]
                  and v["receipt"]["code"] == exp["code"]
                  and v["boxCount"] == exp["count"],
                  {"got": (v["status"], v["receipt"]["code"], v["boxCount"]),
                   "cause": v["receipt"].get("cause")})
        chk.check(f"{label} {no} receipt has explicit cause",
                  bool(v["receipt"].get("cause")))

    inv = http_get(http_port, "/inventory")
    chk.check(f"{label}: final inventory total = 7",
              inv["totalBoxes"] == 7, inv)
    chk.check(f"{label}: committed trip order",
              inv["committedTrips"] == SHORT_EXPECTED["committedTripOrder"],
              inv["committedTrips"])

    # Mismatch receipt carries the concrete numbers.
    mm = views["C-SHORT-MISMATCH"]["receipt"]
    chk.check(f"{label}: mismatch receipt numbers (declared 4 vs actual 3)",
              mm["confirmDeclared"] == 4 and mm["verifiedCount"] == 3
              and "不符" in mm["cause"], mm)

    # Conflict receipt retains both conflicting detail sets.
    cf = views["C-SHORT-CONFLICT"]
    chk.check(f"{label}: conflict pair retained with both details",
              len(cf["conflicts"]) == 1
              and cf["conflicts"][0]["firstDetail"]["weightKg"] == 10.0
              and cf["conflicts"][0]["secondDetail"]["weightKg"] == 99.0,
              cf["conflicts"])

    # Truncated trip: two complete pending details queryable by trip number.
    tr = views["C-SHORT-TRUNC"]
    tr_nos = [b["boxNo"] for b in tr["boxes"]]
    chk.check(f"{label}: truncated trip keeps 2 pending boxes queryable",
              tr["receipt"]["code"] == "truncated_record"
              and tr_nos == ["BX-T-001", "BX-T-002"]
              and tr["receipt"].get("leftoverBytes", 0) > 0,
              {"boxNos": tr_nos,
               "leftoverBytes": tr["receipt"].get("leftoverBytes"),
               "preview": tr["receipt"].get("leftoverPreview")})

    # Isolation: failed trips' reused box numbers belong to the next legal trip.
    nxt = views["C-SHORT-NEXT"]
    chk.check(f"{label}: next trip owns reused box numbers, no merging",
              {b["boxNo"] for b in nxt["boxes"]} == {"BX-M-001", "BX-C-001"})
    inv_full = http_get(http_port, "/inventory?full=1")
    for no in ("BX-M-001", "BX-C-001"):
        chk.check(f"{label}: ledger {no} -> C-SHORT-NEXT",
                  inv_full["boxes"][no]["tripNo"] == "C-SHORT-NEXT",
                  inv_full["boxes"].get(no))
    # Failed trips must not have posted anything under their own numbers.
    chk.check(f"{label}: failed trips absent from committed order",
              "C-SHORT-MISMATCH" not in inv["committedTrips"]
              and "C-SHORT-CONFLICT" not in inv["committedTrips"]
              and "C-SHORT-TRUNC" not in inv["committedTrips"])

    # Idempotent resend.
    good = views["C-SHORT-GOOD"]
    chk.check(f"{label}: resend returned existing receipt, no double posting",
              len(good["resendAttempts"]) == 1
              and good["receipt"]["receiptId"] == "RCpt-C-SHORT-GOOD-ok"
              and inv["totalBoxes"] == 7,
              {"resendAttempts": good["resendAttempts"],
               "receiptId": good["receipt"]["receiptId"]})

    # Encoding-specific checks.
    if encoding == "ascii":
        g = views["C-SHORT-GOOD"]
        cn = [b for b in g["boxes"] if b["boxNo"] == "BX-箱号-甲-002"]
        chk.check("escaped \\uXXXX box number decoded to Chinese",
                  len(cn) == 1, [b["boxNo"] for b in g["boxes"]])
        if cn:
            depth = json_depth(cn[0]["record"]["detail"]["depthNote"])
            chk.check("eight-level legal description survived escape",
                       depth == 8, f"depth={depth}")
        # The quote/backslash record must parse and round-trip.
        q = [b for b in g["boxes"] if b["boxNo"] == "BX-G-004"]
        chk.check("escaped quote/backslash record parsed",
                  len(q) == 1 and '引号"' in q[0]["record"]["detail"]["note"])
    else:
        g = views["C-SHORT-GOOD"]
        cn = [b for b in g["boxes"] if b["boxNo"] == "BX-箱号-甲-002"]
        chk.check("direct UTF-8 Chinese box number present", len(cn) == 1)
        depth = json_depth(cn[0]["record"]["detail"]["depthNote"]) if cn else 0
        chk.check("eight-level description present in UTF-8 run", depth == 8,
                  f"depth={depth}")

    return {"timing": {no: {"firstBoxOffsetMs": v["firstBoxOffsetMs"],
                            "confirmOffsetMs": v["confirmOffsetMs"],
                            "terminalOffsetMs": v["terminalOffsetMs"]}
                       for no, v in views.items()},
            "inventory": inv}


def main() -> int:
    os.makedirs(ART, exist_ok=True)
    run_root = os.path.join(ART, "e2e-runs")
    chk = CheckList()
    report: Dict[str, Any] = {"checks": [], "runs": {}}

    live_metrics = live_visibility_probe(chk, run_root)
    report["runs"]["live"] = live_metrics

    # Server B: direct UTF-8, whole block.
    srv_b = ServerProcess(os.path.join(run_root, "short-utf8-whole"))
    try:
        if not srv_b.wait_healthy():
            chk.check("utf8/whole server healthy", False,
                      open(srv_b.server_log, errors="replace").read()[-2000:])
        else:
            conns = connections_for_scenario("short", "utf8")
            stats = replay_connections("127.0.0.1", srv_b.tcp_port, conns,
                                       mode="whole")
            chk.check("utf8/whole replay sent all bytes",
                      stats["bytes"] == sum(len(c) for c in conns), stats)
            contract = assert_short_contract(chk, srv_b.http_port,
                                             "utf8-whole", "utf8")
            events = srv_b.read_events()
            tl = check_event_timeline(events, chk, "utf8-whole")
            report["runs"]["short_utf8_whole"] = {**contract, **tl,
                                                  "replay": stats}
    finally:
        srv_b.stop()

    # Server C: escaped ASCII, byte-at-a-time.
    srv_c = ServerProcess(os.path.join(run_root, "short-ascii-byte"))
    try:
        if not srv_c.wait_healthy():
            chk.check("ascii/byte server healthy", False,
                      open(srv_c.server_log, errors="replace").read()[-2000:])
        else:
            conns = connections_for_scenario("short", "ascii")
            stats = replay_connections("127.0.0.1", srv_c.tcp_port, conns,
                                       mode="byte")
            chk.check("ascii/byte replay sent all bytes",
                      stats["bytes"] == sum(len(c) for c in conns),
                      {"bytes": stats["bytes"], "chunks": stats["chunks"]})
            contract = assert_short_contract(chk, srv_c.http_port,
                                             "ascii-byte", "ascii")
            events = srv_c.read_events()
            tl = check_event_timeline(events, chk, "ascii-byte")
            report["runs"]["short_ascii_byte"] = {**contract, **tl,
                                                  "replay": stats}
    finally:
        srv_c.stop()

    report["checks"] = chk.checks
    report["passed"] = chk.passed
    out = os.path.join(ART, "e2e_result.json")
    with open(out, "w", encoding="utf-8") as fh:
        json.dump(report, fh, ensure_ascii=False, indent=2)
    print(f"\nE2E {sum(c['ok'] for c in chk.checks)}/"
          f"{len(chk.checks)} checks passed; PASSED={chk.passed}")
    print("wrote", out)
    return 0 if chk.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
