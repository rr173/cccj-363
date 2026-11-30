"""Incremental framing over byte chunks."""

from __future__ import annotations

import re
from dataclasses import dataclass

_ANSI_RE = re.compile(
    rb"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|[@-_])"
)


def strip_ansi(data: bytes) -> str:
    return _ANSI_RE.sub(b"", data).decode("utf-8", "replace").replace("\r", "")


@dataclass
class Frame:
    start: int               # absolute offset of data[0]
    data: bytes              # raw bytes exactly as read from the pty


@dataclass
class ParsedLine:
    offset: int              # absolute offset of the first byte of the line
    text: str
    kind: str
    body: str
    seq: str | None = None
    pid: int | None = None
    code: int | None = None

    def as_dict(self) -> dict:
        return {
            "offset": self.offset,
            "line": self.text,
            "kind": self.kind,
            "seq": self.seq,
            "pid": self.pid,
            "code": self.code,
        }


MAX_LINE = 64 * 1024   # an unterminated run longer than this is discarded


class LineParser:
    """Incremental line splitter with bounded memory.

    A very long line without a newline (e.g. a giant paste echo) would
    otherwise grow the buffer without bound; such a run is dropped rather
    than retained, since it is not useful for the line-history feature.
    """

    def __init__(self) -> None:
        self.buf = bytearray()
        self.buf_start = 0   # absolute offset of buf[0]

    def feed(self, absolute_start: int, chunk: bytes) -> list[ParsedLine]:
        if not self.buf:
            self.buf_start = absolute_start
        out: list[ParsedLine] = []
        self.buf += chunk
        while True:
            idx = self.buf.find(b"\n")
            if idx < 0:
                break
            raw = bytes(self.buf[:idx])
            line_offset = self.buf_start
            del self.buf[: idx + 1]
            self.buf_start += idx + 1
            parsed = parse_line(raw, line_offset)
            if parsed is not None:
                out.append(parsed)
        if len(self.buf) > MAX_LINE:
            # Give up on this unterminated run; resume at the next read.
            self.buf_start += len(self.buf)
            self.buf.clear()
        return out

    def flush(self) -> ParsedLine | None:
        if not self.buf:
            return None
        raw = bytes(self.buf)
        self.buf.clear()
        self.buf_start += len(raw)
        return parse_line(raw, self.buf_start - len(raw))


_TS_RE = re.compile(r"^\[\d+(?:\.\d+)?\] (.*)$")
_PID_RE = re.compile(r"^pid=(\d+) session=(\S+)$")
_DONE_RE = re.compile(r"^DONE (\d+)$")


def parse_line(raw: bytes, offset: int) -> ParsedLine | None:
    text = strip_ansi(raw)
    if not text.strip():
        return None
    m = _TS_RE.match(text)
    body = m.group(1) if m else text
    kind = "text"
    seq = None
    pid = None
    code = None
    pm = _PID_RE.match(body)
    if pm:
        kind, pid = "pid", int(pm.group(1))
    elif _DONE_RE.match(body):
        kind, code = "done", int(_DONE_RE.match(body).group(1))
    elif body.startswith("ECHO "):
        kind, seq = "echo", body[5:]
    return ParsedLine(offset=offset, text=text, kind=kind, body=body, seq=seq, pid=pid, code=code)
