"""Read-only access to a recorded PTY byte stream.

The reader only ever touches files written by :mod:`ptysvc.recorder`:

* ``recording.json`` describes the durable manifest — saved segment spans and
  ranges that were never recorded;
* ``seg-*.log`` files hold length-prefixed chunk records.  Each record is
  ``u32 header length | JSON header | raw pty bytes`` where the header carries
  the chunk's absolute byte offset.

Offsets everywhere are the *original* absolute PTY offsets of the exercise,
never re-based per link or per page.  Ranges missing from the segment files
are returned to callers as explicit gap spans; this module never fabricates
the bytes.
"""

from __future__ import annotations

import json
import os
import struct

from .recorder import COMPLETE, merge_ranges


class RecordingError(Exception):
    pass


def load_manifest(manifest_path: str) -> dict:
    """Load and validate a recording manifest given its full file path."""
    try:
        with open(manifest_path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, ValueError) as exc:
        raise RecordingError(f"recording manifest unreadable: {exc}") from exc
    if not isinstance(data, dict) or "status" not in data:
        raise RecordingError("recording manifest is malformed")
    data.setdefault("segments", [])
    data.setdefault("gaps", [])
    return data


def is_publishable(manifest: dict) -> bool:
    return manifest.get("status") == COMPLETE


def segment_index(recording_dir: str, segment: dict) -> list[tuple[int, int, int]]:
    """Return ``[(absolute_offset, payload_length, file_position), ...]``.

    The index is built by scanning one segment file; segment files are capped
    by the recorder so the scan stays cheap.  A torn trailing record (a write
    that died mid-chunk) is detected by checking the payload really exists and
    is silently dropped, so partial bytes are never mistaken for saved data.
    """
    path = os.path.join(recording_dir, segment["file"])
    out: list[tuple[int, int, int]] = []
    try:
        with open(path, "rb") as fh:
            total = os.fstat(fh.fileno()).st_size
            pos = 0
            while pos < total:
                head = fh.read(4)
                if len(head) < 4:
                    break
                (hlen,) = struct.unpack(">I", head)
                header_raw = fh.read(hlen)
                if len(header_raw) < hlen:
                    break
                try:
                    header = json.loads(header_raw.decode())
                    length = int(header["len"])
                except (ValueError, TypeError):
                    break
                payload_pos = pos + 4 + hlen
                if payload_pos + length > total:
                    # Torn trailing chunk: its payload was never fully written.
                    break
                out.append((int(header["off"]), length, payload_pos))
                fh.seek(length, os.SEEK_CUR)
                pos = payload_pos + length
    except OSError as exc:
        raise RecordingError(f"segment {segment.get('file')} unreadable: {exc}") from exc
    return out


class RecordingReader:
    """Reads saved bytes of one recording in absolute PTY coordinates."""

    def __init__(self, cfg, session_id: str):
        self.cfg = cfg
        self.session_id = session_id
        self.dir = cfg.recording_dir(session_id)
        self.manifest = load_manifest(cfg.recording_state_path(session_id))
        self._indexes: dict[str, list[tuple[int, int, int]]] = {}
        self.gaps = merge_ranges(self.manifest.get("gaps", []))

    @property
    def final_offset(self) -> int:
        return int(self.manifest["final_offset"])

    @property
    def saved_ranges(self) -> list[tuple[int, int]]:
        return [(int(s["start"]), int(s["end"])) for s in self.manifest["segments"]
                if int(s["end"]) > int(s["start"])]

    def chunk_ranges(self) -> list[tuple[int, int]]:
        """Exact ``[offset, offset+len)`` span of every durable chunk record.

        Unlike :attr:`saved_ranges` (coarse per-segment windows) this reflects
        bytes genuinely present on disk, including holes inside one segment's
        window left by a bounded-queue drop.
        """
        out: list[tuple[int, int]] = []
        for seg in self.manifest["segments"]:
            for off, length, _pos in self._index_for(seg):
                out.append((off, off + length))
        return sorted(out)

    def _index_for(self, segment: dict) -> list[tuple[int, int, int]]:
        key = segment["file"]
        idx = self._indexes.get(key)
        if idx is None:
            idx = segment_index(self.dir, segment)
            self._indexes[key] = idx
        return idx

    def read(self, offset: int, max_bytes: int) -> tuple[bytes, int]:
        """Read up to *max_bytes* saved bytes starting at absolute *offset*.

        Bytes belonging to a manifest gap are not present in the segment files,
        so the read stops at the first missing byte.  The returned offset is
        the absolute position of the first returned byte (clamped into saved
        data); an empty result means nothing is saved at or after *offset*.
        """
        if max_bytes <= 0:
            return b"", offset
        out = bytearray()
        cursor = offset
        for seg in self.manifest["segments"]:
            if len(out) >= max_bytes:
                break
            if int(seg["end"]) <= cursor:
                continue
            if int(seg["start"]) > cursor:
                # A missing range (eviction/gap) starts here; never skip it.
                break
            path = os.path.join(self.dir, seg["file"])
            with open(path, "rb") as fh:
                for abs_off, length, payload_pos in self._index_for(seg):
                    if len(out) >= max_bytes:
                        break
                    chunk_end = abs_off + length
                    if chunk_end <= cursor:
                        continue
                    if abs_off > cursor:
                        # Missing bytes inside a segment window: stop here.
                        return bytes(out), offset
                    local = cursor - abs_off
                    take = min(length - local, max_bytes - len(out))
                    fh.seek(payload_pos + local)
                    piece = fh.read(take)
                    if len(piece) != take:
                        raise RecordingError("short read from recording segment")
                    out += piece
                    cursor += take
            if cursor < int(seg["end"]):
                break
        return bytes(out), offset
