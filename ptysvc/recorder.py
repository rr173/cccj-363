"""Durable raw-byte recording of one PTY exercise.

The recorder is a *separate* data path from the live :class:`~ptysvc.ring.Ring`
used for online spectators:

* every byte returned by a PTY ``read()`` is offered to the recorder at its
  absolute byte offset, regardless of whether the ring has since evicted it;
* bytes are persisted by a dedicated worker thread into length-prefixed
  segment files.  The event loop only enqueues references to byte chunks, so a
  slow or stalled disk never blocks the PTY reader, the exercise process or
  any spectator;
* the hand-off queue is byte-bounded (``recording_queue_bytes``).  When
  storage cannot keep up, the bytes that do not fit are **not** buffered
  without limit: they become explicit *gap* ranges in the manifest instead.
  A gap is never presented as saved data;
* each session has a configured retention budget
  (``recording_budget_bytes``).  Once the durable segments exceed it the
  oldest bytes are deleted and their range is declared as a budget gap;
* the manifest (``recording.json``) is the durable truth about which ranges
  are saved, which ranges were not recorded, and whether the whole output
  range could ever be accounted for.

Lifecycle
---------
``recording``  the exercise is live (or the daemon is still finalizing)
``complete``   the PTY tail was actually read to the end (the session's
               ``final_offset`` is known) and the manifest durably accounts
               for the whole range ``[0, final_offset)`` as saved bytes plus
               explicit gaps.  Such a recording is publishable; pages render
               gap ranges instead of pretending the bytes exist.
``interrupted`` the daemon disappeared before it could confirm the drained
               tail: the true end of the output is unknown, so the recording
               must never be published as a finished replay.
``failed``     the recorder could not be initialised at all.
"""

from __future__ import annotations

import json
import logging
import os
import queue
import struct
import threading
import time

from .config import save_json_atomic

log = logging.getLogger("ptysvc.recorder")

RECORDING = "recording"
COMPLETE = "complete"
INTERRUPTED = "interrupted"
FAILED = "failed"

# Segment files are capped so their on-disk index scan stays cheap, while a
# normal exercise still only uses a handful of them.
_MAX_SEGMENT = 8 * 1024 * 1024
_SENTINEL = object()


def merge_ranges(ranges: list[dict]) -> list[dict]:
    """Merge overlapping/adjacent ``{"a","b",...}`` ranges, keeping the
    reason of the earliest range in each merged run."""
    out: list[dict] = []
    for r in sorted((dict(x) for x in ranges), key=lambda x: (x["a"], x["b"])):
        if not out or r["a"] > out[-1]["b"]:
            out.append(r)
        else:
            out[-1]["b"] = max(out[-1]["b"], r["b"])
    return out


class Recorder:
    """Owns the recording directory of one session.

    The event loop calls :meth:`record_chunk` (non-blocking) and
    :meth:`finish`; a single worker thread performs every blocking disk
    operation.  Accounting state mutated by the producer (``total_end``,
    declared gaps) is only read back from the worker through
    :meth:`_snapshot` under a lock.
    """

    def __init__(self, cfg, session_id: str) -> None:
        self.cfg = cfg
        self.session_id = session_id
        self.dir = cfg.recording_dir(session_id)
        self.manifest_path = cfg.recording_state_path(session_id)
        self.budget = int(cfg.recording_budget_bytes)
        self.queue_limit = int(cfg.recording_queue_bytes)
        self.segment_target = self._segment_target()
        # Fault-injection knob (0 = off): after this many durable segment
        # bytes the worker simulates a storage I/O error and declares the rest
        # as explicit gaps.  Intended for drills and reproducible tests.
        self.fail_after = int(getattr(cfg, "recording_fail_after_bytes", 0) or 0)

        # Producer-visible state (event loop thread).
        self.status = RECORDING
        self.created_at = time.time()
        self.updated_at = self.created_at
        self.total_end = 0
        self.bytes_dropped = 0
        self.final_offset: int | None = None
        self.exit: dict | None = None
        self.interrupted_reason: str | None = None
        self._lock = threading.Lock()
        self._gaps: list[dict] = []

        # Bounded hand-off: items are (offset, data) tuples or sentinels.
        self._q: queue.Queue = queue.Queue()
        self._queued_bytes = 0
        self._storage_dead = False
        self._init_error: str | None = None

        # Worker-only state.
        self._thread: threading.Thread | None = None
        self._fh = None
        self._seg_path: str | None = None
        self._seg_bytes = 0
        self._seg_start: int | None = None
        self._seg_end = 0
        self._seg_index = -1
        self._segments: list[dict] = []
        self._saved_until = 0
        self._bytes_saved = 0
        self._evicted_until = 0
        self._durable_written = 0
        self._last_fsync = 0.0
        self._last_manifest = 0.0
        self._done = threading.Event()

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    def _segment_target(self) -> int:
        # Keep roughly four segments within the budget so eviction can delete
        # whole files without thrashing one micro-segment per chunk.  Clamp to
        # sane bounds for both very small (test/drill) and very large budgets.
        target = max(512, min(self.budget // 4, _MAX_SEGMENT))
        return min(target, max(512, self.budget))

    def start(self) -> None:
        """Create the recording directory and launch the worker thread."""
        try:
            os.makedirs(self.dir, mode=0o700, exist_ok=True)
        except OSError as exc:
            self._init_error = f"recording init failed: {exc}"
            self.status = FAILED
            self.interrupted_reason = self._init_error
            log.exception("recorder for %s failed to initialise", self.session_id)
            self._write_manifest()
            return
        self._thread = threading.Thread(
            target=self._worker_main, name=f"recorder-{self.session_id[:8]}",
            daemon=True)
        self._thread.start()

    @classmethod
    def resume(cls, cfg, session_id: str) -> "Recorder":
        """Reconstruct recorder state after a daemon restart (no exercise).

        A manifest left in ``recording`` means the previous daemon vanished
        before it could confirm the drained PTY tail: the recording is
        ``interrupted`` and must not be published as a finished replay.
        """
        rec = cls(cfg, session_id)
        data = rec._read_manifest()
        if data is None:
            rec.status = INTERRUPTED
            rec.interrupted_reason = "manifest_missing_after_restart"
            rec._write_manifest()
            return rec
        rec.status = str(data.get("status", RECORDING))
        rec.total_end = int(data.get("total_end", 0))
        rec.bytes_dropped = int(data.get("bytes_dropped", 0))
        rec.final_offset = data.get("final_offset")
        rec.exit = data.get("exit")
        rec.interrupted_reason = data.get("interrupted_reason")
        rec._gaps = list(data.get("gaps", []))
        # Rebuild worker-side counters from the persisted manifest so a later
        # read (no new chunks are expected in resume mode) is consistent.
        rec._segments = list(data.get("segments", []))
        rec._saved_until = int(data.get("saved_until", 0))
        rec._bytes_saved = int(data.get("bytes_saved", 0))
        rec._evicted_until = int(data.get("evicted_until", 0))
        if rec.status == RECORDING:
            rec.status = INTERRUPTED
            rec.interrupted_reason = "daemon_stopped_before_final_confirmation"
            log.warning("recording %s marked interrupted: %s",
                        session_id, rec.interrupted_reason)
            rec._write_manifest()
        return rec

    def mark_interrupted(self, reason: str) -> None:
        """Best-effort durable interruption marker while shutting down alive."""
        if self.status != RECORDING:
            return
        self.status = INTERRUPTED
        self.interrupted_reason = reason
        self._write_manifest()

    def finish(self, exit_info: dict | None, final_offset: int) -> str:
        """Drain the queue and publish the final manifest.

        Runs on the event loop thread but blocks at most until the worker has
        drained the bounded queue.  Anything still queued once the worker
        stops (or any byte the durable chunks do not cover) is converted into
        an explicit gap *before* the coverage decision, so a finished
        recording can never silently mislabel an undeclared hole as saved.
        Returns the resulting status.
        """
        if self.status == FAILED or self._init_error is not None:
            return self.status
        if self._thread is not None:
            self._q.put(_SENTINEL)
            self._done.wait(timeout=15.0)
            # The worker is stopped: every item still in the queue was never
            # durable; declare its range as an explicit gap.
            self._drain_remaining_as_gaps()
        self.final_offset = int(final_offset)
        self.exit = exit_info
        # Defensive net: derive any remaining uncovered tail as a gap so the
        # published manifest always reconciles to the full output range.
        self._declare_uncovered_tail(final_offset)
        if self.status == RECORDING:
            if self._accounting_covers(self.final_offset):
                self.status = COMPLETE
            else:
                self.status = INTERRUPTED
                self.interrupted_reason = "saved ranges and gaps do not cover full output"
        self._write_manifest(force=True)
        return self.status

    def _drain_remaining_as_gaps(self) -> None:
        while True:
            try:
                item = self._q.get_nowait()
            except queue.Empty:
                return
            if item is _SENTINEL:
                continue
            offset, data = item
            with self._lock:
                self._queued_bytes = max(0, self._queued_bytes - len(data))
                self._declare_gap_locked(offset, offset + len(data),
                                         "recording_queue_full")

    def _declare_uncovered_tail(self, final_offset: int) -> None:
        """Mark any byte not backed by a durable chunk as an explicit gap."""
        try:
            from .replay_reader import segment_index

            covered: list[tuple[int, int]] = []
            for seg in self._segments:
                for off, length, _pos in segment_index(self.dir, seg):
                    covered.append((off, off + length))
        except OSError:
            covered = []
        with self._lock:
            covered.extend((int(g["a"]), int(g["b"])) for g in self._gaps)
        covered.sort()
        cursor = 0
        holes: list[tuple[int, int]] = []
        for a, b in covered:
            if a > cursor:
                holes.append((cursor, a))
            cursor = max(cursor, b)
        if cursor < final_offset:
            holes.append((cursor, final_offset))
        with self._lock:
            for a, b in holes:
                self._declare_gap_locked(a, b, "not_flushed_before_finalize")

    # ------------------------------------------------------------------
    # producer side (event loop; must never block or raise)
    # ------------------------------------------------------------------
    def record_chunk(self, offset: int, data: bytes) -> None:
        if not data or self.status != RECORDING:
            return
        with self._lock:
            self.total_end = max(self.total_end, offset + len(data))
            if self._storage_dead or self._init_error is not None:
                # Storage is gone for good: never enqueue (the worker has
                # stopped draining), declare the whole range as a gap so no
                # byte can end up neither saved nor accounted for.
                self._declare_gap_locked(offset, offset + len(data),
                                         "storage_io_error")
                return
            if self._queued_bytes + len(data) > self.queue_limit:
                self._declare_gap_locked(offset, offset + len(data),
                                         "recording_queue_full")
                return
            self._queued_bytes += len(data)
        self._q.put((offset, data))

    def _declare_gap_locked(self, a: int, b: int, why: str) -> None:
        if b <= a:
            return
        # Insert into the ordered gap list, merging with any overlapping or
        # adjacent range.  Only bytes not already inside a gap are counted, so
        # the same range arriving through several failure paths is never
        # double-counted and an earlier hole is never swallowed by a tail merge.
        merged = merge_ranges(self._gaps + [{"a": a, "b": b, "why": why}])
        before = sum(g["b"] - g["a"] for g in self._gaps)
        after = sum(g["b"] - g["a"] for g in merged)
        self.bytes_dropped += max(0, after - before)
        self._gaps = merged

    # ------------------------------------------------------------------
    # worker thread: all blocking disk I/O lives here
    # ------------------------------------------------------------------
    def _worker_main(self) -> None:
        try:
            self._open_segment()
            self._write_manifest(force=True)
            while True:
                item = self._q.get()
                if item is _SENTINEL:
                    self._close_segment()
                    break
                offset, data = item
                with self._lock:
                    self._queued_bytes -= len(data)
                    dead = self._storage_dead
                if dead:
                    with self._lock:
                        self._declare_gap_locked(offset, offset + len(data),
                                                 "storage_io_error")
                    continue
                self._write_chunk(offset, data)
                if self._storage_dead:
                    # Storage just died: every chunk still queued will never be
                    # written.  Drain and gap-mark it now so no byte is left in
                    # the "neither saved nor declared" limbo.
                    self._mark_queued_as_gaps()
                self._write_manifest_throttled()
        except Exception:
            log.exception("recorder worker failed for %s", self.session_id)
            with self._lock:
                self._storage_dead = True
            self._mark_queued_as_gaps()
        finally:
            self._done.set()

    def _mark_queued_as_gaps(self) -> None:
        while True:
            try:
                item = self._q.get_nowait()
            except queue.Empty:
                return
            if item is _SENTINEL:
                # Re-post so a concurrent finish() still terminates the loop.
                self._q.put(_SENTINEL)
                return
            offset, data = item
            with self._lock:
                self._queued_bytes = max(0, self._queued_bytes - len(data))
                self._declare_gap_locked(offset, offset + len(data),
                                         "storage_io_error")

    def _write_chunk(self, offset: int, data: bytes) -> None:
        try:
            if self.fail_after and self._durable_written >= self.fail_after:
                raise OSError("recording_fail_after_bytes reached (injected fault)")
            if self._fh is None:
                self._open_segment()
            if self._seg_bytes and self._seg_bytes >= self.segment_target:
                self._rotate_segment()
            header = json.dumps(
                {"t": "chunk", "off": offset, "len": len(data)},
                separators=(",", ":")).encode()
            self._fh.write(struct.pack(">I", len(header)))
            self._fh.write(header)
            self._fh.write(data)
            self._seg_bytes += len(header) + 4 + len(data)
            self._durable_written += len(data)
            if self._seg_start is None:
                self._seg_start = offset
            self._seg_end = offset + len(data)
            self._saved_until = max(self._saved_until, offset + len(data))
            self._bytes_saved += len(data)
            self._evict_if_over_budget()
            self._fsync_if_due()
        except OSError as exc:
            log.warning("recorder storage failed for %s: %s", self.session_id, exc)
            with self._lock:
                self._storage_dead = True
                self._declare_gap_locked(offset, offset + len(data),
                                         "storage_io_error")

    def _open_segment(self) -> None:
        self._seg_index += 1
        name = f"seg-{self._seg_index:06d}.log"
        self._seg_path = os.path.join(self.dir, name)
        self._fh = open(self._seg_path, "ab", buffering=0)
        try:
            os.chmod(self._seg_path, 0o600)
        except OSError:
            pass
        self._seg_bytes = 0
        self._seg_start = None
        self._seg_end = 0
        with self._lock:
            start_hint = self.total_end
        self._segments.append({"file": name, "start": start_hint,
                              "end": start_hint, "bytes": 0})

    def _rotate_segment(self) -> None:
        self._flush_segment_locked()
        self._close_segment()
        self._open_segment()

    def _flush_segment_locked(self) -> None:
        if not self._segments or self._seg_start is None:
            return
        self._segments[-1]["start"] = self._seg_start
        self._segments[-1]["end"] = self._seg_end
        self._segments[-1]["bytes"] = self._seg_end - self._seg_start

    def _close_segment(self) -> None:
        self._flush_segment_locked()
        if self._fh is not None:
            try:
                self._fh.flush()
                os.fsync(self._fh.fileno())
            except OSError:
                pass
            try:
                self._fh.close()
            except OSError:
                pass
        self._fh = None
        self._seg_path = None

    def _evict_if_over_budget(self) -> None:
        """Enforce the retention budget, oldest bytes first.

        Whole chunk records are removed from the oldest segment until the
        retained total fits the budget (a chunk is never split).  When an
        entire segment is trimmed away its file is deleted.  Every removed
        byte range becomes an explicit ``budget_eviction`` gap, and counters
        are recomputed from real chunk records so they cannot drift.
        """
        from .replay_reader import segment_index

        while self._retained_bytes() > self.budget:
            oldest = self._segments[0]
            try:
                index = segment_index(self.dir, oldest)
            except OSError:
                with self._lock:
                    self._storage_dead = True
                return
            # Choose leading chunks whose removal still keeps us at/over the
            # budget; stop before a removal would under-shoot.
            drop_chunks: list[tuple[int, int]] = []
            running = self._retained_bytes()
            for off, length, _pos in index:
                if running - length >= self.budget:
                    drop_chunks.append((off, length))
                    running -= length
                else:
                    break
            if not drop_chunks:
                # Dropping the next chunk would under-shoot; keep the bounded
                # overshoot (at most one chunk larger than the headroom).
                self._bytes_saved = self._retained_bytes()
                return
            cut = drop_chunks[-1][0] + drop_chunks[-1][1]
            fully_removed = cut >= int(oldest["end"])
            try:
                if fully_removed:
                    # Close/reopen the live handle if this is the open file,
                    # then delete the whole segment.
                    path = os.path.join(self.dir, oldest["file"])
                    if self._fh is not None and self._seg_path == path:
                        self._close_segment()
                    os.unlink(path)
                    if self._fh is None:
                        self._open_segment()
                else:
                    self._trim_segment_file(oldest, cut)
            except OSError:
                with self._lock:
                    self._storage_dead = True
                return
            self._account_drop(drop_chunks[0][0], cut)
            self._evicted_until = max(self._evicted_until, cut)
            if fully_removed:
                self._segments.remove(oldest)
            else:
                oldest["start"] = cut
                oldest["bytes"] = int(oldest["end"]) - cut
        self._bytes_saved = self._retained_bytes()

    def _retained_bytes(self) -> int:
        """Payload bytes currently held, from authoritative chunk records.

        Segment start/end metadata is only refreshed at flush boundaries, so
        the on-disk chunk index is the source of truth while a segment is still
        being appended to.
        """
        from .replay_reader import segment_index

        total = 0
        for seg in self._segments:
            try:
                total += sum(length for _o, length, _p in
                             segment_index(self.dir, seg))
            except OSError:
                a, b = int(seg["start"]), int(seg["end"])
                total += max(0, b - a)
        return total

    def _account_drop(self, a: int, b: int) -> None:
        # _declare_gap_locked is the single place that advances bytes_dropped,
        # so eviction accounting can never double-count.
        if b > a:
            with self._lock:
                self._declare_gap_locked(a, b, "budget_eviction")

    def _trim_segment_file(self, segment: dict, cut: int) -> None:
        """Rewrite one segment file keeping chunk records at/after *cut*."""
        from .replay_reader import segment_index

        path = os.path.join(self.dir, segment["file"])
        index = segment_index(self.dir, segment)
        kept = [(off, length, pos) for off, length, pos in index if off + length > cut]
        tmp_path = path + ".trim"
        with open(path, "rb") as src, open(tmp_path, "wb") as dst:
            for off, length, pos in kept:
                local = max(0, cut - off)
                new_off = max(off, cut)
                src.seek(pos + local)
                payload = src.read(length - local)
                header = json.dumps(
                    {"t": "chunk", "off": new_off, "len": len(payload)},
                    separators=(",", ":")).encode()
                dst.write(struct.pack(">I", len(header)))
                dst.write(header)
                dst.write(payload)
            dst.flush()
            os.fsync(dst.fileno())
        os.replace(tmp_path, path)
        if self._fh is not None and self._seg_path == path:
            self._fh.close()
            self._fh = open(path, "ab", buffering=0)
            self._seg_bytes = sum(length for _o, length, _p in kept)
            self._seg_start = cut
            self._seg_end = max((o + l for o, l, _p in kept), default=cut)

    def _fsync_if_due(self, force: bool = False) -> None:
        now = time.time()
        interval = float(self.cfg.recording_fsync_interval)
        if self._fh is None:
            return
        if force or interval <= 0 or now - self._last_fsync >= interval:
            try:
                self._fh.flush()
                os.fsync(self._fh.fileno())
                self._last_fsync = now
            except OSError:
                with self._lock:
                    self._storage_dead = True

    # ------------------------------------------------------------------
    # manifest
    # ------------------------------------------------------------------
    def _read_manifest(self) -> dict | None:
        try:
            with open(self.manifest_path, "r", encoding="utf-8") as fh:
                return json.load(fh)
        except (OSError, ValueError):
            return None

    def _write_manifest_throttled(self) -> None:
        if time.time() - self._last_manifest >= 0.2:
            self._write_manifest()

    def _write_manifest(self, force: bool = False) -> None:
        self._flush_segment_locked()
        with self._lock:
            # Persist the merge back into the authoritative list so later
            # coverage decisions never see fragmented, overlapping gaps.
            self._gaps = merge_ranges(list(self._gaps))
            gaps = list(self._gaps)
            total_end = self.total_end
            bytes_dropped = self.bytes_dropped
            storage_dead = self._storage_dead
        payload = {
            "version": 1,
            "session_id": self.session_id,
            "status": self.status,
            "created_at": self.created_at,
            "updated_at": time.time(),
            "budget_bytes": self.budget,
            "total_end": total_end,
            "saved_until": self._saved_until,
            "bytes_saved": self._bytes_saved,
            "bytes_dropped": bytes_dropped,
            "final_offset": self.final_offset,
            "exit": self.exit,
            "interrupted_reason": self.interrupted_reason,
            "evicted_until": self._evicted_until,
            "storage_dead": storage_dead,
            "segments": list(self._segments),
            "gaps": gaps,
        }
        try:
            os.makedirs(self.dir, mode=0o700, exist_ok=True)
            save_json_atomic(self.manifest_path, payload)
            self._last_manifest = time.time()
        except OSError:
            log.warning("could not persist recording manifest for %s",
                        self.session_id, exc_info=True)

    def _accounting_covers(self, final_offset: int) -> bool:
        """True iff durable chunk records plus declared gaps cover the whole
        ``[0, final_offset)`` range.

        Segment windows alone are not contiguous evidence (a queue-full gap
        can sit inside one segment's window), so the saved side is derived
        from the actual chunk records on disk rather than segment metadata.
        """
        saved: list[tuple[int, int]] = []
        try:
            from .replay_reader import segment_index

            for seg in self._segments:
                for off, length, _pos in segment_index(self.dir, seg):
                    saved.append((off, off + length))
        except OSError:
            return False
        with self._lock:
            gap_ranges = [(int(g["a"]), int(g["b"])) for g in self._gaps]
        intervals = sorted(saved + gap_ranges)
        cursor = 0
        for a, b in intervals:
            if a > cursor:
                return False
            cursor = max(cursor, b)
        return cursor >= final_offset

    def public_view(self) -> dict:
        with self._lock:
            gaps = list(self._gaps)
            bytes_dropped = self.bytes_dropped
        return {
            "session_id": self.session_id,
            "status": self.status,
            "publishable": self.status == COMPLETE,
            "total_end": self.total_end,
            "saved_until": self._saved_until,
            "final_offset": self.final_offset,
            "exit": self.exit,
            "interrupted_reason": self.interrupted_reason,
            "budget_bytes": self.budget,
            "bytes_saved": self._bytes_saved,
            "bytes_dropped": bytes_dropped,
            "evicted_until": self._evicted_until,
            "segments": list(self._segments),
            "gaps": merge_ranges(gaps),
            "updated_at": time.time(),
        }
