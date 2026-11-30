"""Byte ring buffer with absolute offsets and stable frame boundaries."""

from __future__ import annotations

import bisect
from dataclasses import dataclass, field


@dataclass
class Frame:
    """A run of bytes as they were returned by one or more pty reads.

    Frames are the unit of eviction: a frame is either fully retained or
    dropped entirely (oldest first).  This makes "the oldest available
    offset" stable and keeps a superseded client's tail un-ambiguous.
    """

    start: int
    data: bytes
    lines: list = field(default_factory=list)  # ParsedLine objects found here


class Ring:
    def __init__(self, capacity: int) -> None:
        self.capacity = max(1, capacity)
        self.frames: list[Frame] = []
        self._starts: list[int] = []
        self.start = 0   # absolute offset of the first retained byte
        self.end = 0     # absolute offset one past the last byte read

    # -- writing -----------------------------------------------------------
    def append(self, data: bytes) -> Frame:
        if not data:
            raise ValueError("empty append")
        frame = Frame(self.end, data)
        self.frames.append(frame)
        self._starts.append(frame.start)
        self.end += len(data)
        self._evict()
        return frame

    def attach_lines(self, start_offset: int, lines: list) -> None:
        """Record parsed lines that begin in the frame containing start_offset."""
        if not lines:
            return
        frame = self.frame_from(start_offset)
        if frame is not None:
            frame.lines.extend(lines)

    def _evict(self) -> None:
        """Keep exactly the newest ``capacity`` bytes.

        The partially evicted frame is trimmed in place, so the retained
        window is exact even when one pty read brought in more than the whole
        ring capacity (e.g. a multi-megabyte flood).  ``start`` therefore
        advances by whole or partial frames and is always a valid offset.
        """
        target = self.end - self.capacity
        if target <= self.start:
            return
        drop = 0
        while drop < len(self.frames):
            frame = self.frames[drop]
            if frame.start + len(frame.data) <= target:
                drop += 1
                continue
            cut = target - frame.start
            if cut > 0:
                # Trim the head of the first surviving frame, and forget the
                # parsed lines that started inside the discarded bytes.
                frame.data = frame.data[cut:]
                frame.start = target
                self._starts[drop] = target
                if frame.lines:
                    frame.lines = [ln for ln in frame.lines if ln.offset >= target]
            break
        if drop:
            del self.frames[:drop]
            del self._starts[:drop]
        self.start = target

    # -- reading -----------------------------------------------------------
    def read(self, offset: int, max_bytes: int | None = None) -> tuple[bytes, int]:
        """Return (bytes, absolute offset of the first returned byte)."""
        frames = self.frames
        if not frames:
            return b"", offset
        i = bisect.bisect_right(self._starts, offset) - 1
        if i < 0:
            i = 0
        first = frames[i]
        begin = max(offset, first.start) - first.start
        first_absolute = first.start + begin
        remaining = None if max_bytes is None else max_bytes
        out = []
        for frame in frames[i:]:
            piece = frame.data[begin:] if frame is first else frame.data
            if remaining is not None:
                if remaining <= 0:
                    break
                piece = piece[:remaining]
                remaining -= len(piece)
            out.append(piece)
            if remaining == 0:
                break
        return b"".join(out), first_absolute

    def contains(self, offset: int) -> bool:
        return self.start <= offset <= self.end

    def frame_from(self, offset: int) -> Frame | None:
        frames = self.frames
        if not frames:
            return None
        i = bisect.bisect_right(self._starts, offset) - 1
        if i < 0:
            return frames[0]
        return frames[i]

    def byte_at(self, offset: int) -> int | None:
        frame = self.frame_from(offset)
        if frame is None or not (frame.start <= offset < frame.start + len(frame.data)):
            return None
        return frame.data[offset - frame.start]

    def find(self, needle: bytes, start: int = 0) -> tuple[int, int] | None:
        """Find *needle* in retained bytes, returning (absolute_start, absolute_end).

        Searches each frame, and also each adjacent frame pair, so a needle
        spanning a read boundary is still found.
        """
        if not needle:
            return None
        pos = max(start, self.start)
        frames = self.frames
        for i, frame in enumerate(frames):
            if frame.start + len(frame.data) <= pos:
                continue
            local = max(pos, frame.start) - frame.start
            idx = frame.data.find(needle, local)
            if idx >= 0:
                return frame.start + idx, frame.start + idx + len(needle)
            if i + 1 < len(frames):
                nxt = frames[i + 1]
                if nxt.start == frame.start + len(frame.data):
                    window = frame.data[max(local, len(frame.data) - len(needle) + 1):] + nxt.data
                    base = frame.start + max(local, len(frame.data) - len(needle) + 1)
                    idx = window.find(needle)
                    if idx >= 0:
                        return base + idx, base + idx + len(needle)
        return None

    def find_line(self, predicate, start_offset: int = 0):
        """Return the first ParsedLine matching *predicate* in retained frames."""
        for frame in self.frames:
            for line in frame.lines:
                if line.offset >= start_offset and predicate(line):
                    return line
        return None
