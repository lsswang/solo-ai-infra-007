"""Incremental UTF-8 JSON-object framer.

The stream is a sequence of independent JSON objects (one per 车次 / 箱件 /
确认), possibly separated by whitespace/newlines, and chunk boundaries may
fall anywhere -- even inside a multi-byte UTF-8 sequence or a string.

``JsonObjectFramer.feed`` accepts arbitrary bytes and returns every *complete*
top-level object slice as soon as its closing brace has been scanned, so a box
record is handed to the audit side in the same ``feed`` call that receives its
last byte -- before the next chunk is read.

The scanner is brace-depth based and string/escape aware (braces inside JSON
strings and ``\\uXXXX`` escapes do not count).  It is amortised O(total bytes):
the scan cursor only advances over new bytes and the buffer is compacted at
object boundaries.
"""

from __future__ import annotations

from typing import List


class FramerError(Exception):
    """Raised when the stream contains a structurally impossible byte."""


class JsonObjectFramer:
    __slots__ = ("buf", "pos", "depth", "in_string", "escaped", "obj_start",
                 "frames_emitted")

    def __init__(self) -> None:
        # Unconsumed bytes (current partial object plus any already-scanned
        # suffix that belongs to a not-yet-started object -- in practice the
        # scanner stays in lock-step with ``pos``).
        self.buf = bytearray()
        # Scan cursor inside ``buf``.
        self.pos = 0
        # Brace depth of the object currently being scanned.  depth == 0 while
        # between top-level objects.
        self.depth = 0
        self.in_string = False
        self.escaped = False
        # Index of the opening '{' of the current top-level object.
        self.obj_start = -1
        self.frames_emitted = 0

    def feed(self, data: bytes) -> List[bytes]:
        """Append ``data`` and return all complete object byte slices."""
        if not data:
            # Empty blocks must be harmless no-ops.
            return []
        self.buf.extend(data)
        frames: List[bytes] = []
        b = self.buf
        n = len(b)

        while self.pos < n:
            c = b[self.pos]

            if self.in_string:
                if self.escaped:
                    # Previous byte was a backslash; this byte is literal.
                    self.escaped = False
                elif c == 0x5C:  # '\\'
                    self.escaped = True
                elif c == 0x22:  # '"'
                    self.in_string = False
                # Any other byte (including raw UTF-8 continuation bytes) is
                # just string content.
            else:
                if c == 0x22:  # '"' starts a JSON string
                    self.in_string = True
                elif c == 0x7B:  # '{'
                    if self.depth == 0:
                        self.obj_start = self.pos
                    self.depth += 1
                elif c == 0x7D:  # '}'
                    if self.depth == 0:
                        # A closing brace with no opening one: corrupt stream.
                        raise FramerError("unexpected '}' outside JSON object")
                    self.depth -= 1
                    if self.depth == 0:
                        # Top-level object complete right here.
                        frame = bytes(b[self.obj_start:self.pos + 1])
                        frames.append(frame)
                        self.frames_emitted += 1
                        # Compact away everything consumed.
                        del b[:self.pos + 1]
                        self.pos = 0
                        n = len(b)
                        self.obj_start = -1
                        self.in_string = False
                        self.escaped = False
                        # depth is already 0; continue scanning the remainder.
                        continue
                # Whitespace, '[', ']', ':' and bare tokens are ignored at
                # top level (the objects themselves are validated with
                # json.loads after framing).

            self.pos += 1

        return frames

    def leftover(self) -> bytes:
        """Return unframed bytes still buffered at end of connection.

        Whitespace-only remainder is normal (trailing newline).  Any non
        whitespace remainder means a record was cut in half.
        """
        return bytes(self.buf)

    def has_half_record(self) -> bool:
        return bool(self.buf.strip())

    def reset(self) -> None:
        self.buf.clear()
        self.pos = 0
        self.depth = 0
        self.in_string = False
        self.escaped = False
        self.obj_start = -1
