"""Core counting-station engine.

Two planes share one streaming ingestion path:

* 审核端 (audit): every *complete* box object immediately becomes a visible
  pending detail for its trip (``box_visible``), queryable by trip number.
* 调度端 (dispatch): the inventory ledger changes **only** when a confirm
  object arrives, the declared count equals the verified box count and no
  conflicting box-number details were seen.

Each TCP connection is one 车次 and owns its own framer buffer; trip state is
keyed by stable trip number.  A committed trip re-sent under the same number
is recognised as an idempotent replay: the existing receipt is returned and
the ledger is untouched.  Failed trips keep their own pending details and are
never merged with a later trip that reuses a box number.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

from .framer import JsonObjectFramer

MiB = 1024 * 1024


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="milliseconds")


def canonical_bytes(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":")).encode("utf-8")


def detail_fingerprint(detail: Any) -> str:
    return hashlib.sha256(canonical_bytes(detail)).hexdigest()[:16]


def json_depth(obj: Any) -> int:
    """Maximum nesting depth of dicts/lists (scalars are depth 0)."""
    if isinstance(obj, dict):
        if not obj:
            return 1
        return 1 + max(json_depth(v) for v in obj.values())
    if isinstance(obj, list):
        if not obj:
            return 1
        return 1 + max(json_depth(v) for v in obj)
    return 0


# --------------------------------------------------------------------------- #
# Event sinks
# --------------------------------------------------------------------------- #

class Collector:
    """In-memory event sink used by the exhaustive matrix."""

    def __init__(self) -> None:
        self.events: List[Dict[str, Any]] = []

    def emit(self, event: Dict[str, Any]) -> None:
        self.events.append(event)


class JsonlSink:
    """Append-only JSONL event timeline for a real server run."""

    def __init__(self, path: str) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._fh = open(path, "a", encoding="utf-8")

    def emit(self, event: Dict[str, Any]) -> None:
        line = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
        with self._lock:
            self._fh.write(line + "\n")
            self._fh.flush()

    def close(self) -> None:
        with self._lock:
            try:
                self._fh.close()
            except Exception:
                pass


# --------------------------------------------------------------------------- #
# Domain records
# --------------------------------------------------------------------------- #

@dataclass
class BoxRecord:
    seq: int
    box_no: str
    raw: bytes                      # exact framed JSON object (wire bytes)
    fingerprint: str
    visible_perf: float             # perf_counter() moment of visibility
    conn_id: str
    detail: Optional[Any] = None   # retained only for conflict evidence


@dataclass
class Conflict:
    box_no: str
    first_seq: int
    first_detail: Any
    second_seq: int
    second_detail: Any


@dataclass
class TripRecord:
    trip_no: str
    conn_id: str
    header_declared: Optional[int] = None
    confirm_declared: Optional[int] = None
    boxes: List[BoxRecord] = field(default_factory=list)
    by_box_no: Dict[str, BoxRecord] = field(default_factory=dict)
    conflicts: List[Conflict] = field(default_factory=list)
    status: str = "open"           # open | committed | rejected
    receipt: Optional[Dict[str, Any]] = None
    created_perf: float = field(default_factory=time.perf_counter)
    first_data_perf: Optional[float] = None
    first_box_perf: Optional[float] = None
    confirm_perf: Optional[float] = None
    terminal_perf: Optional[float] = None
    resend_attempts: List[Dict[str, Any]] = field(default_factory=list)
    parse_errors: List[str] = field(default_factory=list)
    wire_total: int = 0           # O(1) cumulative framed wire bytes

    @property
    def wire_bytes(self) -> int:
        return self.wire_total


# --------------------------------------------------------------------------- #
# Station
# --------------------------------------------------------------------------- #

class Station:
    def __init__(self, sink: Optional[Any] = None, name: str = "station") -> None:
        self.name = name
        self.t0 = time.perf_counter()
        self._lock = threading.RLock()
        self._sink: Any = sink or Collector()
        self._event_index = 0
        self.trips: Dict[str, TripRecord] = {}
        # Dispatch ledger -- mutated only on a successful commit.
        self.ledger_total_boxes = 0
        self.ledger_boxes: Dict[str, Dict[str, Any]] = {}
        self.committed_trips: List[str] = []
        # Compact in-memory timeline for /events (full detail lives in sink).
        self.timeline: List[Dict[str, Any]] = []
        self.connections_seen = 0
        self.frames_seen = 0
        self.bytes_seen = 0

    # -- event plumbing ---------------------------------------------------- #
    def emit(self, ev: str, **fields: Any) -> Dict[str, Any]:
        with self._lock:
            self._event_index += 1
            event = {
                "i": self._event_index,
                "t": round(time.perf_counter() - self.t0, 6),
                "wall": now_iso(),
                "ev": ev,
                **fields,
            }
            self.timeline.append({k: v for k, v in event.items()
                                  if k not in ("wall",)})
            if len(self.timeline) > 200000:
                del self.timeline[:100000]
        self._sink.emit(event)
        return event

    # -- connection lifecycle ---------------------------------------------- #
    def open_connection(self, conn_id: str) -> "Connection":
        with self._lock:
            self.connections_seen += 1
        self.emit("connection_open", conn=conn_id)
        return Connection(self, conn_id)

    def _get_trip(self, trip_no: str, conn_id: str) -> TripRecord:
        rec = self.trips.get(trip_no)
        if rec is None:
            rec = TripRecord(trip_no=trip_no, conn_id=conn_id)
            self.trips[trip_no] = rec
        return rec

    # -- frame dispatch ---------------------------------------------------- #
    def on_frame(self, conn: "Connection", raw: bytes) -> None:
        self.frames_seen += 1
        self.bytes_seen += len(raw)
        try:
            msg = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            self.emit("parse_error", conn=conn.conn_id,
                      error=f"{type(exc).__name__}: {exc}", bytes=len(raw))
            if conn.trip_no:
                rec = self.trips.get(conn.trip_no)
                if rec is not None:
                    rec.parse_errors.append(str(exc))
            return

        if not isinstance(msg, dict) or "kind" not in msg:
            self.emit("parse_error", conn=conn.conn_id,
                      error="message is not a JSON object with 'kind'",
                      bytes=len(raw))
            return

        kind = msg.get("kind")
        try:
            if kind == "trip":
                self._handle_trip(conn, msg)
            elif kind == "box":
                self._handle_box(conn, msg, raw)
            elif kind == "confirm":
                self._handle_confirm(conn, msg)
            else:
                self.emit("parse_error", conn=conn.conn_id,
                          error=f"unknown kind {kind!r}")
        except Exception as exc:  # defensive: one bad frame must not kill conn
            self.emit("parse_error", conn=conn.conn_id,
                      error=f"handler {kind}: {type(exc).__name__}: {exc}")

    def _handle_trip(self, conn: "Connection", msg: Dict[str, Any]) -> None:
        trip_no = msg.get("tripNo")
        declared = msg.get("declaredBoxes")
        if not isinstance(trip_no, str) or not trip_no:
            self.emit("parse_error", conn=conn.conn_id,
                      error="trip message missing stable tripNo")
            return
        if declared is not None and (not isinstance(declared, int)
                                     or isinstance(declared, bool)
                                     or declared < 0):
            self.emit("parse_error", conn=conn.conn_id,
                      error=f"bad declaredBoxes {declared!r}")
            return

        conn.trip_no = trip_no
        with self._lock:
            rec = self.trips.get(trip_no)
            is_resend = rec is not None and rec.status == "committed"
            if rec is None:
                rec = TripRecord(trip_no=trip_no, conn_id=conn.conn_id,
                                 header_declared=declared)
                if conn.first_data_perf is not None:
                    rec.first_data_perf = conn.first_data_perf
                self.trips[trip_no] = rec
            else:
                if declared is not None:
                    rec.header_declared = declared
                if conn.first_data_perf is not None and rec.first_data_perf is None:
                    rec.first_data_perf = conn.first_data_perf
            conn.resend = is_resend

        self.emit("trip_identity", conn=conn.conn_id, trip=trip_no,
                  declared=declared, resend=is_resend)
        if is_resend:
            self.emit("resend_detected", conn=conn.conn_id, trip=trip_no,
                      original_receipt_code=rec.receipt and rec.receipt.get("code"))

    def _handle_box(self, conn: "Connection", msg: Dict[str, Any],
                    raw: bytes) -> None:
        trip_no = msg.get("tripNo")
        seq = msg.get("seq")
        box_no = msg.get("boxNo")
        detail = msg.get("detail")
        if not isinstance(trip_no, str) or not isinstance(box_no, str) \
                or not isinstance(seq, int) or isinstance(seq, bool):
            self.emit("parse_error", conn=conn.conn_id,
                      error="box message needs tripNo/seq(int)/boxNo(str)")
            return

        with self._lock:
            rec = self.trips.get(trip_no)
            if rec is None:
                # A box before any trip identity: create the record so the
                # data is still attributable, but flag protocol order.
                rec = TripRecord(trip_no=trip_no, conn_id=conn.conn_id)
                self.trips[trip_no] = rec
                self.emit("parse_error", conn=conn.conn_id, trip=trip_no,
                          error="box arrived before trip identity")

            if conn.resend:
                # Replayed committed trip: timeline stays observable, canonical
                # audit/ledger state is never mutated.
                self.emit("box_visible", conn=conn.conn_id, trip=trip_no,
                          seq=seq, boxNo=box_no, wire=len(raw), resend=True)
                conn.box_count += 1
                return

            fp = detail_fingerprint(detail) if detail is not None else "null"
            bp = BoxRecord(seq=seq, box_no=box_no, raw=raw, fingerprint=fp,
                            visible_perf=time.perf_counter(),
                            conn_id=conn.conn_id)
            if rec.first_box_perf is None:
                rec.first_box_perf = bp.visible_perf
            rec.boxes.append(bp)
            rec.wire_total += len(raw)
            conn.box_count += 1

            prior = rec.by_box_no.get(box_no)
            if prior is not None and prior.fingerprint != fp:
                # Keep both conflicting detail sets as receipt evidence; the
                # first detail is re-parsed from its retained exact wire frame.
                try:
                    first_detail = json.loads(prior.raw.decode("utf-8")).get("detail")
                except Exception:
                    first_detail = None
                conflict = Conflict(box_no=box_no, first_seq=prior.seq,
                                    first_detail=first_detail,
                                    second_seq=seq, second_detail=detail)
                rec.conflicts.append(conflict)
                self.emit("conflict_detected", conn=conn.conn_id, trip=trip_no,
                           boxNo=box_no, firstSeq=prior.seq, secondSeq=seq,
                           firstFingerprint=prior.fingerprint,
                           secondFingerprint=fp)
            elif prior is None:
                rec.by_box_no[box_no] = bp
            # Identical re-occurrence of the same box number is a duplicate
            # delivery; it does not create a conflict.

        # Audit visibility point: emitted synchronously inside feed(), i.e.
        # before the caller reads the next chunk.
        self.emit("box_visible", conn=conn.conn_id, trip=trip_no, seq=seq,
                  boxNo=box_no, wire=len(raw),
                  pendingBoxes=len(rec.boxes),
                  pendingBytes=rec.wire_total)

    def _handle_confirm(self, conn: "Connection", msg: Dict[str, Any]) -> None:
        trip_no = msg.get("tripNo")
        declared = msg.get("declaredBoxes")
        if not isinstance(trip_no, str) or not trip_no:
            self.emit("parse_error", conn=conn.conn_id,
                      error="confirm message missing tripNo")
            return
        if not isinstance(declared, int) or isinstance(declared, bool) \
                or declared < 0:
            self.emit("parse_error", conn=conn.conn_id, trip=trip_no,
                      error=f"bad confirm declaredBoxes {declared!r}")
            return

        with self._lock:
            rec = self.trips.get(trip_no)
            if rec is None:
                rec = TripRecord(trip_no=trip_no, conn_id=conn.conn_id)
                self.trips[trip_no] = rec

            rec.confirm_declared = declared
            rec.confirm_perf = time.perf_counter()
            if conn.resend and rec.status == "committed":
                rec.resend_attempts.append({
                    "conn": conn.conn_id, "at": now_iso(),
                    "boxMessages": conn.box_count,
                    "declared": declared,
                })
                receipt = rec.receipt
                self.emit("confirm_received", conn=conn.conn_id, trip=trip_no,
                          declared=declared, resend=True)
                self.emit("resend_returned", conn=conn.conn_id, trip=trip_no,
                          code=(receipt or {}).get("code"),
                          existingReceiptId=(receipt or {}).get("receiptId"),
                          resendCount=len(rec.resend_attempts))
                return

            self.emit("confirm_received", conn=conn.conn_id, trip=trip_no,
                      declared=declared)
            self._finalize_locked(conn, rec, source="confirm")

    def _finalize_locked(self, conn: "Connection", rec: TripRecord,
                         source: str) -> None:
        """Decide commit vs rejection. Caller holds self._lock."""
        if rec.status == "committed":
            return

        reasons: List[str] = []
        if rec.conflicts:
            reasons.append("conflicting_box_details")
        if rec.confirm_declared is not None \
                and rec.confirm_declared != len(rec.boxes):
            reasons.append("declaration_mismatch")
        if rec.parse_errors:
            reasons.append("malformed_record")

        if not reasons:
            # ---- Dispatch commit: the ONLY place the ledger changes ------ #
            for bp in rec.boxes:
                self.ledger_boxes[bp.box_no] = {
                    "tripNo": rec.trip_no, "seq": bp.seq,
                    "conn": bp.conn_id,
                }
            self.ledger_total_boxes += len(rec.boxes)
            self.committed_trips.append(rec.trip_no)
            rec.status = "committed"
            rec.terminal_perf = time.perf_counter()
            rec.receipt = self._make_receipt(rec, status="committed",
                                             code="ok", reasons=[],
                                             source=source)
            self.emit("trip_committed", conn=conn.conn_id, trip=rec.trip_no,
                      count=len(rec.boxes),
                      inventoryTotal=self.ledger_total_boxes,
                      receiptId=rec.receipt["receiptId"])
            return

        primary = reasons[0]
        rec.status = "rejected"
        rec.terminal_perf = time.perf_counter()
        rec.receipt = self._make_receipt(rec, status="rejected",
                                         code=primary, reasons=reasons,
                                         source=source)
        self.emit("trip_rejected", conn=conn.conn_id, trip=rec.trip_no,
                  code=primary, reasons=reasons,
                  verifiedCount=len(rec.boxes),
                  confirmDeclared=rec.confirm_declared,
                  receiptId=rec.receipt["receiptId"])

    def _make_receipt(self, rec: TripRecord, status: str, code: str,
                      reasons: List[str], source: str) -> Dict[str, Any]:
        cause_text = {
            "ok": "车末确认收到，申报箱数与已核明细吻合，库存已入账。",
            "declaration_mismatch": (
                f"车末申报 {rec.confirm_declared} 箱与已收齐明细 "
                f"{len(rec.boxes)} 箱不符，库存不入账。"),
            "conflicting_box_details": (
                "同一箱号出现两套相互冲突的明细，无法核销，库存不入账。"),
            "truncated_record": (
                "车次连接结束时最后一条记录只到达半条（JSON 未闭合），"
                "无法完整核验，库存不入账。"),
            "missing_confirmation": (
                "连接结束前未收到车末确认对象，无法触发入账，库存不入账。"),
            "malformed_record": "流中存在无法解析的记录，库存不入账。",
        }.get(code, f"核验未通过：{','.join(reasons)}，库存不入账。")

        conflicts = [
            {
                "boxNo": c.box_no,
                "firstSeq": c.first_seq,
                "firstDetail": c.first_detail,
                "secondSeq": c.second_seq,
                "secondDetail": c.second_detail,
            }
            for c in rec.conflicts
        ]
        return {
            "receiptId": f"RCpt-{rec.trip_no}-{code}",
            "tripNo": rec.trip_no,
            "status": status,
            "code": code,
            "reasons": reasons,
            "cause": cause_text,
            "source": source,
            "headerDeclared": rec.header_declared,
            "confirmDeclared": rec.confirm_declared,
            "verifiedCount": len(rec.boxes),
            "pendingBoxCount": len(rec.boxes),
            "conflicts": conflicts,
            "recordedAt": now_iso(),
        }

    # -- connection end ----------------------------------------------------- #
    def close_connection(self, conn: "Connection", leftover: bytes) -> None:
        with self._lock:
            rec = self.trips.get(conn.trip_no) if conn.trip_no else None
            half = bool(leftover.strip())

            if rec is not None and rec.status == "open" and not conn.resend:
                if half:
                    # Half a record at end of trip: definitive failure cause.
                    rec.confirm_declared = rec.confirm_declared
                    rec.status = "rejected"
                    rec.terminal_perf = time.perf_counter()
                    preview = leftover[:120].decode("utf-8", "replace")
                    rec.receipt = self._make_receipt(
                        rec, status="rejected", code="truncated_record",
                        reasons=["truncated_record"], source="connection_eof")
                    rec.receipt["leftoverBytes"] = len(leftover)
                    rec.receipt["leftoverPreview"] = preview
                    self.emit("trip_rejected", conn=conn.conn_id,
                              trip=rec.trip_no, code="truncated_record",
                              reasons=["truncated_record"],
                              verifiedCount=len(rec.boxes),
                              leftoverBytes=len(leftover),
                              receiptId=rec.receipt["receiptId"])
                elif rec.confirm_perf is None:
                    rec.status = "rejected"
                    rec.terminal_perf = time.perf_counter()
                    rec.receipt = self._make_receipt(
                        rec, status="rejected", code="missing_confirmation",
                        reasons=["missing_confirmation"], source="connection_eof")
                    self.emit("trip_rejected", conn=conn.conn_id,
                              trip=rec.trip_no, code="missing_confirmation",
                              reasons=["missing_confirmation"],
                              verifiedCount=len(rec.boxes),
                              receiptId=rec.receipt["receiptId"])
            elif half:
                self.emit("trailing_half_record", conn=conn.conn_id,
                          trip=conn.trip_no, leftoverBytes=len(leftover))

            self.emit("connection_closed", conn=conn.conn_id,
                      trip=conn.trip_no, halfLeftover=half,
                      leftoverBytes=len(leftover))

    # -- query plane -------------------------------------------------------- #
    def trip_view(self, trip_no: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            rec = self.trips.get(trip_no)
            if rec is None:
                return None
            boxes = []
            for bp in rec.boxes:
                item: Dict[str, Any] = {
                    "seq": bp.seq,
                    "boxNo": bp.box_no,
                    "wireBytes": len(bp.raw),
                    "visibleOffsetMs": None,
                    "record": None,
                }
                if rec.first_data_perf is not None and bp.visible_perf:
                    item["visibleOffsetMs"] = round(
                        (bp.visible_perf - rec.first_data_perf) * 1000, 3)
                # Return the full legal record (Chinese / escaped box numbers /
                # nested descriptions) parsed back from the exact wire bytes.
                try:
                    item["record"] = json.loads(bp.raw.decode("utf-8"))
                except Exception:
                    item["record"] = bp.raw.decode("utf-8", "replace")
                boxes.append(item)

            def off(p: Optional[float]) -> Optional[float]:
                if p is None or rec.first_data_perf is None:
                    return None
                return round((p - rec.first_data_perf) * 1000, 3)

            return {
                "tripNo": rec.trip_no,
                "status": rec.status,
                "headerDeclared": rec.header_declared,
                "confirmDeclared": rec.confirm_declared,
                "boxCount": len(rec.boxes),
                "wireBytes": rec.wire_bytes,
                "firstBoxOffsetMs": off(rec.first_box_perf),
                "confirmOffsetMs": off(rec.confirm_perf),
                "terminalOffsetMs": off(rec.terminal_perf),
                "boxes": boxes,
                "conflicts": [
                    {"boxNo": c.box_no, "firstSeq": c.first_seq,
                     "firstDetail": c.first_detail, "secondSeq": c.second_seq,
                     "secondDetail": c.second_detail}
                    for c in rec.conflicts],
                "receipt": rec.receipt,
                "resendAttempts": list(rec.resend_attempts),
                "parseErrors": list(rec.parse_errors),
            }

    def list_trips(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [
                {"tripNo": r.trip_no, "status": r.status,
                 "boxCount": len(r.boxes),
                 "code": (r.receipt or {}).get("code"),
                 "wireBytes": r.wire_bytes}
                for r in self.trips.values()
            ]

    def inventory_view(self, full: bool = False) -> Dict[str, Any]:
        with self._lock:
            view: Dict[str, Any] = {
                "totalBoxes": self.ledger_total_boxes,
                "committedTripCount": len(self.committed_trips),
                "committedTrips": list(self.committed_trips),
                "distinctBoxNumbers": len(self.ledger_boxes),
            }
            if full:
                view["boxes"] = dict(self.ledger_boxes)
            return view

    def diagnostics(self) -> Dict[str, Any]:
        import resource
        rss_kib = 0
        hwm_kib = 0
        try:
            with open("/proc/self/status", "r", encoding="utf-8") as fh:
                for line in fh:
                    if line.startswith("VmRSS:"):
                        rss_kib = int(line.split()[1])
                    elif line.startswith("VmHWM:"):
                        hwm_kib = int(line.split()[1])
        except OSError:
            pass
        return {
            "rssKib": rss_kib,
            "vmHwmKib": hwm_kib,
            "ruMaxRssKib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "trips": len(self.trips),
            "timelineEvents": len(self.timeline),
            "framesSeen": self.frames_seen,
            "bytesSeen": self.bytes_seen,
        }


class Connection:
    """One TCP connection = one trip. Owns the byte framer."""

    def __init__(self, station: Station, conn_id: str) -> None:
        self.station = station
        self.conn_id = conn_id
        self.framer = JsonObjectFramer()
        self.trip_no: Optional[str] = None
        self.resend = False
        self.box_count = 0
        self.first_data_perf: Optional[float] = None
        self.closed = False

    def feed(self, data: bytes) -> None:
        if data and self.first_data_perf is None:
            self.first_data_perf = time.perf_counter()
            self.station.emit("conn_first_data", conn=self.conn_id,
                              bytes=len(data))
        frames = self.framer.feed(data)
        for raw in frames:
            self.station.on_frame(self, raw)

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        leftover = self.framer.leftover()
        self.station.close_connection(self, leftover)
