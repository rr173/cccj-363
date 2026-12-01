"""Fast unit tests for recording accounting and page classification.

No PTY or HTTP here: these pin the pure offset/span rules that the end-to-end
tests in ``test_replay.py`` exercise more expensively.
"""

from __future__ import annotations


from ptysvc import page, recorder as rmod
from ptysvc.config import Config
from ptysvc import replay_reader


# ---------------------------------------------------------------------------
# range merging
# ---------------------------------------------------------------------------
def test_merge_ranges_coalesces_overlapping_and_adjacent():
    gaps = [
        {"a": 10, "b": 20, "why": "x"},
        {"a": 15, "b": 25, "why": "y"},   # overlaps
        {"a": 25, "b": 30, "why": "z"},   # adjacent
        {"a": 100, "b": 110, "why": "w"}, # separate
    ]
    out = rmod.merge_ranges(gaps)
    assert [(g["a"], g["b"]) for g in out] == [(10, 30), (100, 110)]
    # earliest reason in a merged run is retained
    assert out[0]["why"] == "x"


def test_union_ranges_coalesces():
    assert page.union_ranges([(1, 5), (4, 8), (20, 22), (22, 24)]) == \
        [(1, 8), (20, 24)]
    assert page.union_ranges([(5, 3)]) == []  # empty/inverted ranges dropped


# ---------------------------------------------------------------------------
# classification precedence and coverage
# ---------------------------------------------------------------------------
def test_classify_partitions_window_without_gaps_or_redactions():
    spans = page.classify_window(0, 100, [(0, 100)], [], [])
    assert spans == [{"type": "data", "start": 0, "end": 100, "reason": None}]


def test_classify_marks_unsaved_as_gap_never_skips():
    # saved [0,40) and [60,100); the middle 20 bytes are a declared gap
    spans = page.classify_window(
        0, 100, [(0, 40), (60, 100)], [(40, 60)], [],
        gap_reasons={(40, 60): "storage_io_error"})
    kinds = [(s["type"], s["start"], s["end"]) for s in spans]
    assert kinds == [("data", 0, 40), ("gap", 40, 60), ("data", 60, 100)]
    assert spans[1]["reason"] == "storage_io_error"
    # full byte coverage, monotone with no jumps
    assert spans[0]["start"] == 0
    for prev, cur in zip(spans, spans[1:]):
        assert prev["end"] == cur["start"]
    assert spans[-1]["end"] == 100


def test_redaction_outranks_gap_and_data():
    # redaction [30,70) overlaps a gap [40,60) and data elsewhere
    spans = page.classify_window(
        0, 100, [(0, 100)], [(40, 60)], [(30, 70)],
        gap_reasons={(40, 60): "budget_eviction"})
    types = [(s["type"], s["start"], s["end"]) for s in spans]
    assert types == [
        ("data", 0, 30),
        ("redaction", 30, 70),
        ("data", 70, 100),
    ]
    # no gap survives inside the redaction
    assert all(s["type"] != "gap" for s in spans)


def test_classify_window_clamps_to_requested_window():
    spans = page.classify_window(50, 80, [(0, 100)], [], [])
    assert spans == [{"type": "data", "start": 50, "end": 80, "reason": None}]


def test_cap_spans_advances_cursor_through_gap_spans():
    spans = [
        {"type": "data", "start": 0, "end": 30, "reason": None},
        {"type": "gap", "start": 30, "end": 60, "reason": "x"},
        {"type": "data", "start": 60, "end": 90, "reason": None},
    ]
    out, nxt = page.cap_spans(spans, 40)
    # first data span (30) + part of the gap (10) fill the 40-byte page
    assert [(s["type"], s["start"], s["end"]) for s in out] == [
        ("data", 0, 30), ("gap", 30, 40)]
    assert nxt == 40
    # empty page keeps the caller's offset instead of rewinding to zero
    out2, nxt2 = page.cap_spans([], 40, at_offset=123)
    assert out2 == [] and nxt2 == 123


# ---------------------------------------------------------------------------
# recorder eviction / gap accounting (no event loop needed: drive the worker
# synchronously through its queue)
# ---------------------------------------------------------------------------
def _drive_recorder(cfg: Config, sid: str, chunks):
    rec = rmod.Recorder(cfg, sid)
    rec.start()
    off = 0
    for data in chunks:
        rec.record_chunk(off, data)
        off += len(data)
    status = rec.finish(None, off)
    return rec, off, status


def test_recorder_complete_with_full_coverage_no_gaps(tmp_path):
    cfg = Config(home=str(tmp_path), recording_budget_bytes=10 ** 9,
                 recording_queue_bytes=10 ** 7, recording_fsync_interval=0.0)
    rec, off, status = _drive_recorder(
        cfg, "s", [b"abc", b"def", b"ghij"])
    assert status == rmod.COMPLETE
    view = rec.public_view()
    assert view["bytes_saved"] == off and view["bytes_dropped"] == 0
    reader = replay_reader.RecordingReader(cfg, "s")
    data, abs_off = reader.read(0, off)
    assert abs_off == 0 and data == b"abcdefghij"


def test_recorder_budget_eviction_is_explicit_gap(tmp_path):
    cfg = Config(home=str(tmp_path), recording_budget_bytes=400,
                 recording_queue_bytes=10 ** 7, recording_fsync_interval=0.0)
    rec, off, status = _drive_recorder(
        cfg, "s", [bytes([i]) * 100 for i in range(8)])
    assert status == rmod.COMPLETE
    view = rec.public_view()
    assert view["bytes_saved"] + view["bytes_dropped"] == off
    assert any(g["why"] == "budget_eviction" for g in view["gaps"])
    # every byte is still accounted for as either data or gap
    reader = replay_reader.RecordingReader(cfg, "s")
    spans = page.classify_window(
        0, off, reader.chunk_ranges(),
        [(g["a"], g["b"]) for g in reader.gaps], [])
    assert sum(s["end"] - s["start"] for s in spans) == off


def test_recorder_storage_fault_leaves_complete_but_gapped(tmp_path):
    cfg = Config(home=str(tmp_path), recording_budget_bytes=10 ** 9,
                 recording_queue_bytes=10 ** 7, recording_fsync_interval=0.0,
                 recording_fail_after_bytes=150)
    rec, off, status = _drive_recorder(
        cfg, "s", [bytes([i]) * 100 for i in range(6)])
    # whole range still reconciled (data + gaps), so it stays publishable
    assert status == rmod.COMPLETE
    view = rec.public_view()
    assert view["bytes_dropped"] > 0
    reader = replay_reader.RecordingReader(cfg, "s")
    spans = page.classify_window(
        0, off, reader.chunk_ranges(),
        [(g["a"], g["b"]) for g in reader.gaps], [])
    assert sum(s["end"] - s["start"] for s in spans) == off


def test_resumed_recorder_without_manifest_is_interrupted(tmp_path):
    cfg = Config(home=str(tmp_path))
    rec = rmod.Recorder.resume(cfg, "ghost")
    assert rec.status == rmod.INTERRUPTED
    assert rec.interrupted_reason == "manifest_missing_after_restart"
