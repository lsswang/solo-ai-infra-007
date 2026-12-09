"""Extract delivery/timing/pending-volume metrics from a server event log."""

from __future__ import annotations

from typing import Any, Dict, List

MiB = 1024 * 1024


def extract_run_metrics(events: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Compute headline numbers from the real JSONL timeline.

    * firstBoxVisibleAtMs  -- first audit visibility, relative to first byte;
    * per-trip confirm / terminal offsets;
    * pendingPeak          -- max cumulative complete-but-unconfirmed box data
                               (boxes and wire bytes) per trip and overall;
    * serverSpanSeconds     -- first byte -> last terminal event.
    """
    first_data_t = None
    first_box_t = None
    per_trip: Dict[str, Dict[str, Any]] = {}
    pending_peak: Dict[str, Dict[str, Any]] = {}
    last_terminal_t = None
    terminal_by_trip: Dict[str, Dict[str, Any]] = {}

    for e in events:
        ev = e.get("ev")
        t = e.get("t", 0.0)
        trip = e.get("trip")
        if ev == "conn_first_data":
            first_data_t = t if first_data_t is None else min(first_data_t, t)
        if ev == "box_visible" and not e.get("resend"):
            if first_box_t is None:
                first_box_t = t
            if trip:
                p = pending_peak.setdefault(
                    trip, {"maxBoxes": 0, "maxBytes": 0, "maxBytesMiB": 0.0})
                p["maxBoxes"] = max(p["maxBoxes"], e.get("pendingBoxes", 0))
                p["maxBytes"] = max(p["maxBytes"], e.get("pendingBytes", 0))
                p["maxBytesMiB"] = round(p["maxBytes"] / MiB, 4)
                slot = per_trip.setdefault(trip, {})
                slot["firstBoxT"] = min(slot.get("firstBoxT", t), t)
        if ev == "confirm_received" and not e.get("resend") and trip:
            per_trip.setdefault(trip, {})["confirmT"] = t
        if ev in ("trip_committed", "trip_rejected") and trip:
            last_terminal_t = t if last_terminal_t is None else max(
                last_terminal_t, t)
            terminal_by_trip[trip] = {
                "code": e.get("code") or ("ok" if ev == "trip_committed" else None),
                "count": e.get("count") or e.get("verifiedCount"),
                "t": t,
            }

    base = first_data_t if first_data_t is not None else 0.0

    def ms(t: Any) -> Any:
        return None if t is None else round((t - base) * 1000, 3)

    trips_timing: Dict[str, Any] = {}
    for trip, slot in per_trip.items():
        term = terminal_by_trip.get(trip, {})
        trips_timing[trip] = {
            "firstBoxVisibleOffsetMs": ms(slot.get("firstBoxT")),
            "confirmOffsetMs": ms(slot.get("confirmT")),
            "terminalOffsetMs": ms(term.get("t")),
            "terminalCode": term.get("code"),
            "terminalCount": term.get("count"),
        }

    overall_peak_bytes = max((p["maxBytes"] for p in pending_peak.values()),
                             default=0)
    overall_peak_boxes = max((p["maxBoxes"] for p in pending_peak.values()),
                             default=0)
    return {
        "firstDataT": round(base, 6),
        "firstBoxVisibleAtMs": ms(first_box_t),
        "serverSpanSeconds": round((last_terminal_t - base), 3)
        if last_terminal_t is not None else None,
        "pendingPeakByTrip": pending_peak,
        "pendingPeakOverall": {
            "boxes": overall_peak_boxes,
            "bytes": overall_peak_bytes,
            "mib": round(overall_peak_bytes / MiB, 4),
        },
        "trips": trips_timing,
        "terminalByTrip": terminal_by_trip,
        "eventCount": len(events),
    }
