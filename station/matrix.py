"""Exhaustive chunking matrix for the short suite.

For each wire encoding (direct UTF-8 and escaped \\uXXXX) the same seven-trip
short input is replayed through the real ``Station``/``Connection``/framer
code under every delivery shape required by the task:

* ``whole``            -- each connection's bytes in one feed;
* ``cut:<ci>:<k>``     -- exactly one single cut at byte ``k`` in one
                          connection (all positions k=0..len, every
                          connection enumerated);
* ``byte``             -- one byte per feed;
* ``empty``            -- fixed-size chunks with empty blocks inserted around
                          them and at start/end.

Every run produces the ordered, transport-independent event signature plus a
final state snapshot.  All shapes must match the ``whole`` golden run event
for event, and the hand-written expected receipts / inventory must hold.
"""

from __future__ import annotations

import json
import os
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

from .engine import Collector, Station
from .scenarios import SHORT_EXPECTED, build_short, encode_conn

# Event fields that carry semantic content.  Deliberately excludes timing
# (t/wall/i) and transport chunk sizes.  ``leftoverBytes`` is stable across
# chunk shapes *within* one encoding but differs between direct-UTF-8 and
# escaped wire representations of the deliberately cut tail, so the
# cross-encoding comparison uses ``_SEMANTIC_KEYS``.
_SIG_KEYS = ("ev", "conn", "trip", "seq", "boxNo", "declared", "resend",
             "code", "reasons", "verifiedCount", "count", "inventoryTotal",
             "leftoverBytes", "firstSeq", "secondSeq",
             "existingReceiptId", "resendCount", "halfLeftover", "error")
_SEMANTIC_KEYS = tuple(k for k in _SIG_KEYS if k != "leftoverBytes")


def _row(e: Dict[str, Any], keys: Tuple[str, ...]) -> Tuple[Any, ...]:
    row = []
    for k in keys:
        v = e.get(k)
        if isinstance(v, list):
            v = tuple(v)
        row.append(v)
    return tuple(row)


def event_signature(events: List[Dict[str, Any]],
                    keys: Tuple[str, ...] = _SIG_KEYS
                    ) -> List[Tuple[Any, ...]]:
    return [_row(e, keys) for e in events]


def semantic_signature(events: List[Dict[str, Any]]) -> List[Tuple[Any, ...]]:
    return event_signature(events, _SEMANTIC_KEYS)


def _normalize_snapshot(snap: Dict[str, Any], for_cross: bool = False
                        ) -> Dict[str, Any]:
    if not for_cross:
        return snap
    for t in snap["trips"].values():
        r = t.get("receipt")
        if r:
            r.pop("leftoverBytes", None)
            r.pop("leftoverPreview", None)
    return snap


def state_snapshot(st: Station) -> Dict[str, Any]:
    trips = {}
    for t in st.list_trips():
        rec = st.trips[t["tripNo"]]
        receipt = dict(rec.receipt or {})
        receipt.pop("recordedAt", None)
        trips[t["tripNo"]] = {
            "status": t["status"], "code": t["code"],
            "boxCount": t["boxCount"],
            "headerDeclared": rec.header_declared,
            "confirmDeclared": rec.confirm_declared,
            "receipt": receipt,
            "conflicts": [
                {"boxNo": c.box_no, "firstSeq": c.first_seq,
                 "secondSeq": c.second_seq}
                for c in rec.conflicts],
        }
    return {"trips": trips, "inventory": st.inventory_view(),
            "committedOrder": list(st.committed_trips)}


def run_with_plans(specs, encoding: str,
                   plans: List[Callable[[int, bytes], List[bytes]]]
                   ) -> Tuple[Station, List[Dict[str, Any]]]:
    """Run the full scenario; ``plans[ci](raw)`` yields chunks per connection."""
    sink = Collector()
    st = Station(sink=sink, name=f"matrix-{encoding}")
    for ci, spec in enumerate(specs):
        raw = encode_conn(spec, encoding)
        conn = st.open_connection(f"C{ci}")
        plan = plans[ci] if len(plans) == len(specs) else plans[0]
        for chunk in plan(ci, raw):
            conn.feed(chunk)
        conn.close()
    return st, sink.events


def whole_plan(_ci: int, raw: bytes) -> List[bytes]:
    return [raw]


def byte_plan(_ci: int, raw: bytes) -> List[bytes]:
    return [raw[i:i + 1] for i in range(len(raw))]


def empty_insert_plan(_ci: int, raw: bytes, chunk: int = 48) -> List[bytes]:
    chunks: List[bytes] = [b""]
    for i in range(0, len(raw), chunk):
        chunks.append(raw[i:i + chunk])
        chunks.append(b"")
    chunks.append(b"")
    return chunks


def cut_plan(target_ci: int, k: int) -> Callable[[int, bytes], List[bytes]]:
    def plan(ci: int, raw: bytes) -> List[bytes]:
        if ci != target_ci:
            return [raw]
        return [raw[:k], raw[k:]]
    return plan


def validate_expected(st: Station) -> List[str]:
    """Check the hand-written outcome contract for the short suite."""
    problems: List[str] = []
    for trip_no, exp in SHORT_EXPECTED.items():
        if not isinstance(exp, dict) or "status" not in exp:
            continue  # manifest keys: resendConnections / totals / order
        view = st.trip_view(trip_no)
        if view is None:
            problems.append(f"missing trip {trip_no}")
            continue
        if view["status"] != exp["status"]:
            problems.append(f"{trip_no}: status {view['status']} != {exp['status']}")
        code = (view["receipt"] or {}).get("code")
        if code != exp["code"]:
            problems.append(f"{trip_no}: code {code} != {exp['code']}")
        if view["boxCount"] != exp["count"]:
            problems.append(f"{trip_no}: boxCount {view['boxCount']} != {exp['count']}")
    inv = st.inventory_view()
    if inv["totalBoxes"] != SHORT_EXPECTED["finalInventoryTotal"]:
        problems.append(f"inventory {inv['totalBoxes']} != "
                        f"{SHORT_EXPECTED['finalInventoryTotal']}")
    if inv["committedTrips"] != SHORT_EXPECTED["committedTripOrder"]:
        problems.append(f"committed order {inv['committedTrips']} != "
                        f"{SHORT_EXPECTED['committedTripOrder']}")

    # Resend connection must have returned the existing receipt and not added.
    good = st.trips["C-SHORT-GOOD"]
    if len(good.resend_attempts) != 1:
        problems.append(f"C-SHORT-GOOD resendAttempts={len(good.resend_attempts)} != 1")
    if good.receipt is None or good.receipt.get("code") != "ok":
        problems.append("C-SHORT-GOOD original receipt missing/not ok")

    # Failed trips' pending details remain separately queryable and the next
    # trip's reused box numbers did not merge into them.
    trunc = st.trip_view("C-SHORT-TRUNC")
    trunc_nos = {b["boxNo"] for b in trunc["boxes"]}
    if trunc_nos != {"BX-T-001", "BX-T-002"}:
        problems.append(f"TRUNC pending box numbers wrong: {trunc_nos}")
    conflict = st.trip_view("C-SHORT-CONFLICT")
    if len(conflict["conflicts"]) != 1:
        problems.append("CONFLICT must retain exactly one conflict pair")
    nxt = st.trip_view("C-SHORT-NEXT")
    next_nos = {b["boxNo"] for b in nxt["boxes"]}
    if next_nos != {"BX-M-001", "BX-C-001"}:
        problems.append(f"NEXT box numbers wrong: {next_nos}")
    # The ledger entries for reused numbers point at the legal next trip.
    for no in ("BX-M-001", "BX-C-001"):
        entry = st.ledger_boxes.get(no)
        if not entry or entry["tripNo"] != "C-SHORT-NEXT":
            problems.append(f"ledger {no} not owned by C-SHORT-NEXT: {entry}")
    return problems


def check_ordering_invariants(events: List[Dict[str, Any]]) -> List[str]:
    """Per-connection lifecycle order and cross-trip confirmation order."""
    problems: List[str] = []
    by_conn: Dict[str, List[Dict[str, Any]]] = {}
    for e in events:
        by_conn.setdefault(e.get("conn", "?"), []).append(e)

    terminal_sequence: List[Tuple[str, str]] = []
    for conn, evs in by_conn.items():
        kinds = [e["ev"] for e in evs]
        if kinds[0] != "connection_open":
            problems.append(f"{conn}: does not start with connection_open")
        if kinds[-1] != "connection_closed":
            problems.append(f"{conn}: does not end with connection_closed")
        try:
            ti = kinds.index("trip_identity")
        except ValueError:
            problems.append(f"{conn}: no trip_identity")
            continue
        # Every box_visible lies after trip identity; boxes precede confirm.
        box_idx = [i for i, k in enumerate(kinds) if k == "box_visible"]
        confirm_idx = [i for i, k in enumerate(kinds) if k == "confirm_received"]
        term_idx = [i for i, k in enumerate(kinds)
                    if k in ("trip_committed", "trip_rejected", "resend_returned")]
        if box_idx and confirm_idx and max(box_idx) > min(confirm_idx):
            problems.append(f"{conn}: a box_visible appears after confirm")
        if confirm_idx and term_idx and min(confirm_idx) > max(term_idx):
            problems.append(f"{conn}: terminal before confirm")
        for e in evs:
            if e["ev"] == "trip_committed":
                terminal_sequence.append((conn, "ok"))
            elif e["ev"] == "trip_rejected":
                terminal_sequence.append((conn, e.get("code", "?")))
            elif e["ev"] == "resend_returned":
                terminal_sequence.append((conn, e.get("code") or "ok"))

    expected_terminal = [
        ("C0", "ok"),                 # empty trip committed
        ("C1", "ok"),                 # good trip committed
        ("C2", "declaration_mismatch"),
        ("C3", "conflicting_box_details"),
        ("C4", "truncated_record"),
        ("C5", "ok"),                 # resend returns existing ok receipt
        ("C6", "ok"),                 # next legal trip committed
    ]
    if terminal_sequence != expected_terminal:
        problems.append(
            f"terminal order {terminal_sequence} != expected {expected_terminal}")
    return problems


def run_matrix(verbose: bool = True) -> Dict[str, Any]:
    specs = build_short()
    result: Dict[str, Any] = {"encodings": {}, "passed": False}
    t_start = time.perf_counter()
    total_configs = 0
    all_problems: List[str] = []

    golden_signatures: Dict[str, List[Tuple[Any, ...]]] = {}
    golden_semantic: Dict[str, List[Tuple[Any, ...]]] = {}
    golden_snapshots: Dict[str, Dict[str, Any]] = {}

    for encoding in ("utf8", "ascii"):
        enc_report: Dict[str, Any] = {"families": {}}
        # ---- golden: whole blocks --------------------------------------- #
        st_gold, ev_gold = run_with_plans(specs, encoding, [whole_plan])
        gold_sig = event_signature(ev_gold)
        gold_snap = state_snapshot(st_gold)
        golden_signatures[encoding] = gold_sig
        golden_semantic[encoding] = semantic_signature(ev_gold)
        golden_snapshots[encoding] = gold_snap

        problems = validate_expected(st_gold)
        problems += check_ordering_invariants(ev_gold)
        all_problems.extend(f"[{encoding}] {p}" for p in problems)

        enc_report["goldenEvents"] = len(ev_gold)
        enc_report["goldenSignatureRows"] = len(gold_sig)

        # ---- byte-by-byte ------------------------------------------------ #
        st_byte, ev_byte = run_with_plans(specs, encoding, [byte_plan])
        byte_match = event_signature(ev_byte) == gold_sig
        byte_snap = state_snapshot(st_byte) == gold_snap
        enc_report["families"]["byte"] = {
            "configs": 1, "eventSignatureMatch": byte_match,
            "stateSnapshotMatch": byte_snap}
        total_configs += 1
        if not (byte_match and byte_snap):
            all_problems.append(f"[{encoding}] byte plan mismatch")

        # ---- empty-block insertion -------------------------------------- #
        st_empty, ev_empty = run_with_plans(specs, encoding, [empty_insert_plan])
        empty_match = event_signature(ev_empty) == gold_sig
        empty_snap = state_snapshot(st_empty) == gold_snap
        enc_report["families"]["emptyBlocks"] = {
            "configs": 1, "eventSignatureMatch": empty_match,
            "stateSnapshotMatch": empty_snap}
        total_configs += 1
        if not (empty_match and empty_snap):
            all_problems.append(f"[{encoding}] empty-block plan mismatch")

        # ---- every possible single cut point ---------------------------- #
        cut_configs = 0
        cut_mismatches: List[str] = []
        for ci, spec in enumerate(specs):
            raw = encode_conn(spec, encoding)
            for k in range(len(raw) + 1):
                plan = cut_plan(ci, k)
                st_cut, ev_cut = run_with_plans(specs, encoding, [plan])
                cut_configs += 1
                total_configs += 1
                if event_signature(ev_cut) != gold_sig:
                    cut_mismatches.append(f"C{ci}:{spec.trip_no}:cut{k}:events")
                elif state_snapshot(st_cut) != gold_snap:
                    cut_mismatches.append(f"C{ci}:{spec.trip_no}:cut{k}:state")
                if len(cut_mismatches) >= 20:
                    break
            if len(cut_mismatches) >= 20:
                break
        enc_report["families"]["singleCut"] = {
            "configs": cut_configs,
            "mismatches": cut_mismatches,
            "match": not cut_mismatches}
        if cut_mismatches:
            all_problems.extend(f"[{encoding}] cut {m}" for m in cut_mismatches)

        result["encodings"][encoding] = enc_report
        if verbose:
            print(f"[{encoding}] golden events={len(ev_gold)} "
                  f"byte={byte_match} empty={empty_match} "
                  f"cuts={cut_configs} mismatches={len(cut_mismatches)}")

    # ---- cross-encoding semantic equality ------------------------------- #
    # Direct UTF-8 and \uXXXX escapes represent the same legal text; compare
    # semantic events (dropping encoding-dependent truncated-tail lengths) and
    # normalized receipts.
    cross = golden_semantic["utf8"] == golden_semantic["ascii"]
    snap_utf8 = _normalize_snapshot(dict(golden_snapshots["utf8"]), True)
    snap_ascii = _normalize_snapshot(dict(golden_snapshots["ascii"]), True)
    snap_cross = snap_utf8 == snap_ascii
    result["crossEncodingEventMatch"] = cross
    result["crossEncodingStateMatch"] = snap_cross
    if not (cross and snap_cross):
        all_problems.append("utf8 vs ascii golden semantic mismatch")

    result["totalConfigurations"] = total_configs
    result["elapsedSeconds"] = round(time.perf_counter() - t_start, 3)
    result["problems"] = all_problems
    result["passed"] = not all_problems
    if verbose:
        print(f"matrix: {total_configs} configurations in "
              f"{result['elapsedSeconds']}s; crossEncoding={cross}/{snap_cross}; "
              f"PASSED={result['passed']}")
        for p in all_problems[:20]:
            print("  PROBLEM:", p)
    return result


def main() -> int:
    out_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                          "artifacts")
    os.makedirs(out_dir, exist_ok=True)
    report = run_matrix()
    path = os.path.join(out_dir, "matrix_result.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, ensure_ascii=False, indent=2)
    print("wrote", path)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
