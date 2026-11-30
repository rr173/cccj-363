"""Fast unit tests for the pure building blocks (no processes involved)."""

from __future__ import annotations

import json

from ptysvc.frames import LineParser
from ptysvc.ring import Ring


def test_ring_exact_capacity_with_oversized_frame():
    ring = Ring(16)
    ring.append(b"A" * 100)
    assert ring.end == 100
    assert ring.start == 84          # exactly 16 bytes retained
    data, off = ring.read(0)
    assert off == 84 and data == b"A" * 16


def test_ring_partial_trim_and_find():
    ring = Ring(8)
    ring.append(b"0123456789")
    ring.append(b"abcdef")
    assert ring.start == 8
    assert ring.read(0)[0] == b"89abcdef"
    assert ring.find(b"9abc") == (9, 13)
    assert ring.find(b"01") is None          # evicted
    # retained bytes are 8..15 = '89abcdef'
    assert ring.byte_at(8) == ord("8")
    assert ring.byte_at(15) == ord("f")
    assert ring.byte_at(16) is None
    assert ring.byte_at(3) is None


def test_ring_offset_alignment_across_frames():
    ring = Ring(1024)
    for chunk in (b"abc", b"defgh", b"ij"):
        ring.append(chunk)
    assert ring.read(4, 3) == (b"efg", 4)
    assert ring.read(9) == (b"j", 9)
    assert ring.read(ring.end) == (b"", ring.end)


def test_line_parser_bounded_on_unterminated_line():
    parser = LineParser()
    lines = parser.feed(0, b"x" * (200 * 1024))
    assert lines == []
    assert len(parser.buf) == 0           # the runaway line was dropped
    # a following normal line is still parsed, at its correct byte offset
    more = parser.feed(200 * 1024, b"\n[1.5] pid=7 session=abc\n")
    assert [ln.kind for ln in more] == ["pid"]
    assert more[0].offset == 200 * 1024 + 1


def test_line_parser_split_multibyte_offsets():
    parser = LineParser()
    text = "中".encode()
    first = text[:2]                      # split inside a character, no newline
    assert parser.feed(0, first) == []
    lines = parser.feed(len(first), text[2:] + b"\n")
    assert lines[0].text == "中"
    assert lines[0].offset == 0          # line starts at the first byte


def test_journal_replay_marks_dangling_intent_unknown(tmp_path):
    from ptysvc import journal

    path = str(tmp_path / "inputs.jsonl")
    with open(path, "w") as fh:
        fh.write(json.dumps({"t": "input", "phase": "intent", "client": "c",
                             "seq": 0, "gen": 1}) + "\n")
        fh.write(json.dumps({"t": "input", "phase": "final", "client": "c",
                             "seq": 0, "gen": 1, "result": "written",
                             "accepted": True}) + "\n")
        fh.write(json.dumps({"t": "input", "phase": "intent", "client": "c",
                             "seq": 1, "gen": 1}) + "\n")
        fh.write('{"t":"input","phase":"fin')   # torn tail written then lost
    state = journal.replay(journal.read_records(path))
    assert state["c"][0]["result"] == "written"
    assert state["c"][1]["result"] == "unknown"
    compact = journal.compact_client(journal.read_records(path), "c")
    assert compact["accepted"] == {"0": "written", "1": "unknown"}
    assert "1" in compact["unknown"]


def test_config_socket_path_stays_short():
    from ptysvc.config import Config

    for home in ("/tmp/p", "/tmp/" + "d" * 120, "/srv/very/long/" + "path/" * 20):
        cfg = Config(home=home)
        assert len(cfg.socket_path("s" * 32).encode()) <= 107, home
