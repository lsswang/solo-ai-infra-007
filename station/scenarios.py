"""Synthetic counting-message scenarios.

All messages are plain Python data; ``encode_conn`` serialises one trip's
independent JSON objects as a UTF-8 JSON stream (compact, one object per line
in the fixture files).  Two wire representations are produced for the short
suite:

* ``utf8``  -- legal Chinese / box numbers sent as direct UTF-8 bytes
                (``ensure_ascii=False``);
* ``ascii`` -- the same text escaped as ``\\uXXXX`` (``ensure_ascii=True``).

The large suite has two trips totalling 24,000 box records (12k + 12k):
the first ends with a half record (bad tail) and the second is a fully legal
trip that follows it.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .engine import json_depth


@dataclass
class ConnSpec:
    cid: str
    trip_no: str
    header_declared: int
    boxes: List[Dict[str, Any]] = field(default_factory=list)
    confirm_declared: Optional[int] = None
    # If set, a further box message is serialised and cut at this fraction to
    # simulate a record that only partially arrived at connection end.
    truncated_box: Optional[Dict[str, Any]] = None
    truncate_frac: float = 0.6
    note: str = ""

    def messages(self) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = [
            {"kind": "trip", "tripNo": self.trip_no,
             "declaredBoxes": self.header_declared}
        ]
        out.extend(self.boxes)
        if self.confirm_declared is not None:
            out.append({"kind": "confirm", "tripNo": self.trip_no,
                        "declaredBoxes": self.confirm_declared})
        return out


def deep_note(depth: int = 8, leaf: str = "周转箱合法说明：防雨、防潮、最多八层嵌套") -> Dict[str, Any]:
    """Build a nested description whose dict nesting depth is exactly ``depth``."""
    obj: Dict[str, Any] = {"text": leaf, "seq": 1}
    for level in range(depth - 1, 0, -1):
        obj = {f"level{level}": obj}
    assert json_depth(obj) == depth, json_depth(obj)
    return obj


def box(trip_no: str, seq: int, box_no: str, detail: Any) -> Dict[str, Any]:
    return {"kind": "box", "tripNo": trip_no, "seq": seq,
            "boxNo": box_no, "detail": detail}


# --------------------------------------------------------------------------- #
# Short suite -- one connection per trip, covering every required outcome.
# --------------------------------------------------------------------------- #

def build_short() -> List[ConnSpec]:
    conns: List[ConnSpec] = []

    # C1: legal empty trip (declared 0, confirmed 0).
    conns.append(ConnSpec(
        cid="C0-EMPTY", trip_no="C-SHORT-EMPTY", header_declared=0,
        confirm_declared=0, note="空车合法"))

    good_boxes = [
        box("C-SHORT-GOOD", 1, "BX-G-001",
            {"sku": "TZX-600400", "name": "标准周转箱",
             "weightKg": 12.5, "stackable": True}),
        box("C-SHORT-GOOD", 2, "BX-箱号-甲-002",
            {"sku": "TZX-深-08", "name": "深嵌套说明箱",
             "depthNote": deep_note(8),
             "tags": ["中文标签", "八层", "legal"]}),
        box("C-SHORT-GOOD", 3, "BX-G-003",
            {"items": [{"code": "A-01", "qty": 2},
                       {"code": "A-02", "qty": 5,
                        "pack": {"inner": [1, 2, {"ok": True}]}}],
             "note": "数组与对象混合嵌套"}),
        box("C-SHORT-GOOD", 4, "BX-G-004",
            {"note": '含引号"与反斜杠\\的合法文本\t制表',
             "escaped": "换行不应出现原始换行: \\n"}),
        box("C-SHORT-GOOD", 5, "BX-G-005",
            {"weightKg": 0, "fragile": None, "count": 0, "ratio": 3.5}),
    ]
    conns.append(ConnSpec(
        cid="C1-GOOD", trip_no="C-SHORT-GOOD", header_declared=5,
        boxes=good_boxes, confirm_declared=5, note="合法五箱，含中文/转义箱号/八层说明"))

    # C3: end-of-trip declaration mismatch (3 details, confirm says 4).
    conns.append(ConnSpec(
        cid="C2-MISMATCH", trip_no="C-SHORT-MISMATCH", header_declared=3,
        boxes=[box("C-SHORT-MISMATCH", i, f"BX-M-{i:03d}",
                   {"weightKg": 10 + i}) for i in range(1, 4)],
        confirm_declared=4, note="车末申报不符：实到3，申报4"))

    # C4: same box number with two conflicting detail sets (count itself matches).
    conns.append(ConnSpec(
        cid="C3-CONFLICT", trip_no="C-SHORT-CONFLICT", header_declared=3,
        boxes=[
            box("C-SHORT-CONFLICT", 1, "BX-C-001",
                {"weightKg": 10.0, "state": "empty", "owner": "甲班"}),
            box("C-SHORT-CONFLICT", 2, "BX-C-002",
                {"weightKg": 8.0, "state": "empty"}),
            box("C-SHORT-CONFLICT", 3, "BX-C-001",
                {"weightKg": 99.0, "state": "loaded", "owner": "乙班"}),
        ],
        confirm_declared=3, note="同箱号两套冲突明细"))

    # C5: two complete boxes then a half record at connection end.
    trunc = box("C-SHORT-TRUNC", 3, "BX-T-003",
                {"weightKg": 7.7, "note": deep_note(6, "半条记录里的八层附近说明")})
    conns.append(ConnSpec(
        cid="C4-TRUNC", trip_no="C-SHORT-TRUNC", header_declared=3,
        boxes=[box("C-SHORT-TRUNC", 1, "BX-T-001", {"weightKg": 11.1}),
               box("C-SHORT-TRUNC", 2, "BX-T-002", {"weightKg": 12.2})],
        truncated_box=trunc, truncate_frac=0.55,
        note="车末只到半条记录"))

    # C6: complete resend of the successful C-SHORT-GOOD trip.
    resend_boxes = [json.loads(json.dumps(b, ensure_ascii=False)) for b in good_boxes]
    for b in resend_boxes:
        b["tripNo"] = "C-SHORT-GOOD"
    conns.append(ConnSpec(
        cid="C5-RESEND", trip_no="C-SHORT-GOOD", header_declared=5,
        boxes=resend_boxes, confirm_declared=5,
        note="已成功车次完整重送，应返还既有结果且不重复入账"))

    # C7: next legal trip reusing box numbers of two failed trips.
    conns.append(ConnSpec(
        cid="C6-NEXT", trip_no="C-SHORT-NEXT", header_declared=2,
        boxes=[
            box("C-SHORT-NEXT", 1, "BX-M-001",
                {"weightKg": 21.0, "trip": "C-SHORT-NEXT", "new": True}),
            box("C-SHORT-NEXT", 2, "BX-C-001",
                {"weightKg": 22.0, "trip": "C-SHORT-NEXT", "new": True}),
        ],
        confirm_declared=2,
        note="失败车之后的合法车，复用失败车箱号但不得并成一条"))

    return conns


SHORT_EXPECTED = {
    "C-SHORT-EMPTY": {"status": "committed", "code": "ok", "count": 0},
    "C-SHORT-GOOD": {"status": "committed", "code": "ok", "count": 5},
    "C-SHORT-MISMATCH": {"status": "rejected", "code": "declaration_mismatch",
                         "count": 3},
    "C-SHORT-CONFLICT": {"status": "rejected",
                         "code": "conflicting_box_details", "count": 3},
    "C-SHORT-TRUNC": {"status": "rejected", "code": "truncated_record",
                      "count": 2},
    "C-SHORT-NEXT": {"status": "committed", "code": "ok", "count": 2},
    # C-SHORT-GOOD appears twice: second connection is an idempotent resend.
    "resendConnections": ["C5-RESEND"],
    "finalInventoryTotal": 7,
    "committedTripOrder": ["C-SHORT-EMPTY", "C-SHORT-GOOD", "C-SHORT-NEXT"],
}


# --------------------------------------------------------------------------- #
# Large suite -- two trips, 24,000 boxes, avg record body <= 192 bytes.
# --------------------------------------------------------------------------- #

LARGE_BAD_TRIP = "L24K-A-BAD"
LARGE_OK_TRIP = "L24K-B-OK"
LARGE_PER_TRIP = 12000
LARGE_AVG_LIMIT = 192


def compact_nest(depth: int, leaf: str = "说明") -> Dict[str, Any]:
    """Compact nested description (short keys) for the high-volume suite."""
    obj: Dict[str, Any] = {"t": leaf}
    for _ in range(depth - 1):
        obj = {"d": obj}
    return obj


def build_large() -> List[ConnSpec]:
    bad_boxes: List[Dict[str, Any]] = []
    for i in range(1, LARGE_PER_TRIP + 1):
        # Mostly shallow, a deterministic sprinkle of deeper legal nesting.
        depth = 8 if i % 97 == 0 else (3 if i % 13 == 0 else 2)
        detail = {
            "k": "TZX",
            "n": "周转箱"[i % 3],          # one Chinese char per record
            "dim": [600, 400] if i % 2 else [400, 300],
            "d": compact_nest(depth, f"第{i}箱"),
        }
        bad_boxes.append(box(LARGE_BAD_TRIP, i, f"LBA-{i:06d}", detail))

    trunc = box(LARGE_BAD_TRIP, LARGE_PER_TRIP + 1,
                f"LBA-{LARGE_PER_TRIP + 1:06d}",
                {"k": "TZX", "n": "坏", "d": compact_nest(7, "半条")})

    ok_boxes: List[Dict[str, Any]] = []
    for i in range(1, LARGE_PER_TRIP + 1):
        depth = 4 if i % 17 == 0 else 2
        detail = {
            "k": "TZX",
            "n": "箱" if i % 2 else "周转",
            "dim": [600, 400, 280],
            "d": compact_nest(depth, f"合法{i}"),
        }
        ok_boxes.append(box(LARGE_OK_TRIP, i, f"LBO-{i:06d}", detail))

    return [
        ConnSpec(cid="L0-BAD-TAIL", trip_no=LARGE_BAD_TRIP,
                 header_declared=LARGE_PER_TRIP, boxes=bad_boxes,
                 truncated_box=trunc, truncate_frac=0.5,
                 note="12000箱收齐后车末半条坏记录，失败但明细可按车次查询"),
        ConnSpec(cid="L1-NEXT-OK", trip_no=LARGE_OK_TRIP,
                 header_declared=LARGE_PER_TRIP, boxes=ok_boxes,
                 confirm_declared=LARGE_PER_TRIP,
                 note="下一合法车12000箱，确认吻合后入账"),
    ]


LARGE_EXPECTED = {
    "trips": [
        {"tripNo": LARGE_BAD_TRIP, "status": "rejected",
         "code": "truncated_record", "count": LARGE_PER_TRIP},
        {"tripNo": LARGE_OK_TRIP, "status": "committed", "code": "ok",
         "count": LARGE_PER_TRIP},
    ],
    "finalInventoryTotal": LARGE_PER_TRIP,
    "totalBoxRecords": 2 * LARGE_PER_TRIP,
}


# --------------------------------------------------------------------------- #
# Serialisation
# --------------------------------------------------------------------------- #

def dumps_msg(msg: Dict[str, Any], encoding: str) -> bytes:
    ensure_ascii = (encoding == "ascii")
    return json.dumps(msg, ensure_ascii=ensure_ascii,
                      separators=(",", ":")).encode("utf-8")


def encode_conn(spec: ConnSpec, encoding: str = "utf8") -> bytes:
    """Encode one connection's full byte stream (objects + newline separators).

    For a truncated connection the final partial record is appended as raw
    bytes cut at ``truncate_frac`` of the would-be complete serialisation.
    """
    out = bytearray()
    for msg in spec.messages():
        out += dumps_msg(msg, encoding)
        out += b"\n"
    if spec.truncated_box is not None:
        tail = dumps_msg(spec.truncated_box, encoding) + b"\n"
        cut = max(1, min(len(tail) - 2, int(len(tail) * spec.truncate_frac)))
        out += tail[:cut]
    return bytes(out)


def record_body_sizes(conns: List[ConnSpec], encoding: str = "utf8") -> List[int]:
    sizes: List[int] = []
    for spec in conns:
        for b in spec.boxes:
            sizes.append(len(dumps_msg(b, encoding)))
    return sizes


def write_fixtures(root: str) -> Dict[str, Any]:
    os.makedirs(root, exist_ok=True)
    manifest: Dict[str, Any] = {"suites": {}}

    for suite, builder, expected in (
        ("short", build_short, SHORT_EXPECTED),
        ("large", build_large, LARGE_EXPECTED),
    ):
        specs = builder()
        suite_dir = os.path.join(root, suite)
        os.makedirs(suite_dir, exist_ok=True)
        suite_meta: Dict[str, Any] = {"connections": []}
        for encoding in ("utf8", "ascii") if suite == "short" else ("utf8",):
            enc_dir = os.path.join(suite_dir, encoding)
            os.makedirs(enc_dir, exist_ok=True)
            for spec in specs:
                data = encode_conn(spec, encoding)
                fname = f"{spec.cid}__{spec.trip_no}.jsonl"
                with open(os.path.join(enc_dir, fname), "wb") as fh:
                    fh.write(data)
                suite_meta["connections"].append({
                    "encoding": encoding, "cid": spec.cid,
                    "tripNo": spec.trip_no, "file": f"{encoding}/{fname}",
                    "bytes": len(data),
                    "boxMessages": len(spec.boxes),
                    "hasTruncatedTail": spec.truncated_box is not None,
                })
        sizes = record_body_sizes(specs, "utf8")
        avg = sum(sizes) / len(sizes)
        suite_meta["recordCount"] = len(sizes)
        suite_meta["avgRecordBodyBytesUtf8"] = round(avg, 2)
        suite_meta["maxRecordBodyBytesUtf8"] = max(sizes)
        suite_meta["expected"] = expected
        manifest["suites"][suite] = suite_meta

    with open(os.path.join(root, "manifest.json"), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, ensure_ascii=False, indent=2)
    return manifest


if __name__ == "__main__":
    import sys
    root = sys.argv[1] if len(sys.argv) > 1 else "artifacts/fixtures"
    m = write_fixtures(root)
    for name, meta in m["suites"].items():
        print(f"[{name}] records={meta['recordCount']} "
              f"avgBody={meta['avgRecordBodyBytesUtf8']}B "
              f"maxBody={meta['maxRecordBodyBytesUtf8']}B")
        for c in meta["connections"]:
            print(f"  {c['encoding']:4s} {c['cid']:14s} {c['tripNo']:16s} "
                  f"{c['bytes']:7d}B boxes={c['boxMessages']} "
                  f"trunc={c['hasTruncatedTail']}")
    avg_large = m["suites"]["large"]["avgRecordBodyBytesUtf8"]
    assert avg_large <= LARGE_AVG_LIMIT, f"avg record {avg_large} > 192"
    print("fixtures written to", root)
