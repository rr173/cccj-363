"""End-to-end acceptance tests for recording + post-practice playback.

Everything drives the public HTTP (+ WebSocket) interface against the real
exercise program in a real PTY.  Recording is a separate data path from the
live ring, so several tests deliberately force ring eviction and prove the
recording still holds (or honestly marks) every byte.
"""

from __future__ import annotations

import asyncio
import base64
import os
import time

import httpx

from conftest import Client, ReplayControlProcess, http_new_session
from ptysvc.config import Config, read_json


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def auth(ctl) -> tuple[str, str]:
    return ctl.instructor_auth


def union(ranges: list[tuple[int, int]]) -> list[tuple[int, int]]:
    out: list[list[int]] = []
    for a, b in sorted(ranges):
        if out and a <= out[-1][1]:
            out[-1][1] = max(out[-1][1], b)
        else:
            out.append([a, b])
    return [(a, b) for a, b in out]


async def start_and_finish(ctl, commands=("quit\n",)) -> tuple[str, int, bytes]:
    """Run one real exercise to a clean exit; return (sid, final, all_bytes)."""
    info = http_new_session(ctl)
    sid = info["session_id"]
    owner = await Client.connect(ctl, sid)
    await owner.pump(0.4)
    claim = await owner.call({"type": "claim"}, "claim_result")
    gen = claim["generation"]
    for seq, line in enumerate(commands):
        await owner.call(
            {"type": "input", "seq": seq, "gen": gen,
             "data": base64.b64encode(line.encode()).decode()},
            "input_result", timeout=20)
        await owner.pump(0.6)
    await owner.wait_until(lambda c: c.final is not None, timeout=15)
    final = owner.final["offset"]
    raw = owner.text()
    await owner.close()
    # let the control process observe the finalized recording manifest
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        r = httpx.get(f"{ctl.base}/recordings/{sid}", auth=auth(ctl), timeout=10)
        if r.status_code == 200 and r.json()["recording"]["status"] == "complete":
            break
        time.sleep(0.1)
    return sid, final, raw


def wait_recording(ctl, sid: str, status: str | None = None, timeout: float = 15) -> dict:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        r = httpx.get(f"{ctl.base}/recordings/{sid}", auth=auth(ctl), timeout=10)
        assert r.status_code == 200, r.text
        last = r.json()
        if status is None or last["recording"]["status"] == status:
            return last
        time.sleep(0.1)
    raise AssertionError(f"recording {sid} did not reach {status}; {last}")

def make_link(ctl, sid: str, start: int, end: int, note: str | None = None) -> dict:
    r = httpx.post(f"{ctl.base}/recordings/{sid}/links",
                   auth=auth(ctl), json={"start": start, "end": end, "note": note},
                   timeout=10)
    assert r.status_code == 201, r.text
    return r.json()


def read_all_pages(ctl, token: str, page_max: int | None = None) -> dict:
    """Follow next_offset until done; collect decoded bytes and span kinds."""
    base = ctl.base
    offset = None
    blobs: list[bytes] = []
    kinds: list[str] = []
    pages = 0
    last = None
    while True:
        params = {}
        if offset is not None:
            params["offset"] = offset
        if page_max is not None:
            params["max_bytes"] = page_max
        r = httpx.get(f"{base}/replay/{token}/pages", params=params, timeout=15)
        assert r.status_code == 200, r.text
        last = r.json()
        pages += 1
        assert pages < 100000, "pagination did not terminate"
        for seg in last["segments"]:
            kinds.append(seg["type"])
            if seg["type"] == "data":
                blobs.append(base64.b64decode(seg["data"]))
        if last["done"]:
            break
        # Every page must make forward progress in absolute offsets; gap and
        # redaction spans advance the cursor exactly like data spans.
        assert last["next_offset"] > last["offset"], last
        offset = last["next_offset"]
    return {"bytes": b"".join(blobs), "kinds": kinds, "pages": pages, "last": last}


# ---------------------------------------------------------------------------
# 1. recording is enabled by config and survives ring-buffer eviction
# ---------------------------------------------------------------------------
def test_recording_survives_ring_eviction(replay_control, tmp_path):
    ctl = replay_control
    health = httpx.get(f"{ctl.base}/healthz", timeout=10).json()
    assert health["playback_enabled"] is True

    async def run():
        sid, final, live_bytes = await start_and_finish(
            ctl, commands=("utf8\n", "flood\n", "quit\n"))
        st = read_json(Config(home=ctl.home).state_path(sid))
        # The live ring retained far less than the whole stream ...
        assert st["end"] - st["start"] <= Config(home=ctl.home).ring_capacity
        rec = wait_recording(ctl, sid, "complete")["recording"]
        assert rec["final_offset"] == final
        # ... while the durable recording accounts for every byte.
        assert rec["status"] == "complete"
        link = make_link(ctl, sid, 0, final)
        got = read_all_pages(ctl, link["token"])
        assert got["last"]["final_offset"] == final
        # No gaps: nothing was dropped.  The recording independently captured
        # the whole stream end to end (the live WS ring could not, which is
        # precisely the separation under test).
        assert "gap" not in got["kinds"]
        assert len(got["bytes"]) == final
        # Markers present in the live capture are also present in the replay.
        assert b"DONE 0" in got["bytes"]
        assert b"FLOOD 32 lines" in got["bytes"]
        # multi-byte UTF-8 split across PTY reads is reconstructed intact
        assert "中文跨读块测试".encode() in got["bytes"]

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 2. non-publishable recordings cannot get links; instructor auth required
# ---------------------------------------------------------------------------
def test_links_require_credentials_and_publishable(replay_control):
    ctl = replay_control

    async def run():
        sid, final, _ = await start_and_finish(ctl)
        # no credentials / wrong credentials
        r = httpx.get(f"{ctl.base}/recordings/{sid}", timeout=10)
        assert r.status_code == 401
        r = httpx.get(f"{ctl.base}/recordings/{sid}",
                      auth=("trainer", "wrong"), timeout=10)
        assert r.status_code == 401
        # empty / inverted / out-of-range ranges are refused
        for bad in ({"start": 0, "end": 0},
                    {"start": 5, "end": 5},
                    {"start": 10, "end": 9},
                    {"start": -1, "end": 1},
                    {"start": 0, "end": final + 1}):
            r = httpx.post(f"{ctl.base}/recordings/{sid}/links",
                           auth=auth(ctl), json=bad, timeout=10)
            assert r.status_code == 400, (bad, r.text)
        # link holder needs no instructor auth but the token is unguessable
        link = make_link(ctl, sid, 0, min(64, final))
        r = httpx.get(f"{ctl.base}/replay/{link['token']}/pages", timeout=10)
        assert r.status_code == 200
        r = httpx.get(f"{ctl.base}/replay/{'nope'*8}/pages", timeout=10)
        assert r.status_code == 404

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 3. paging stays inside the link range, uses absolute offsets, page capped
# ---------------------------------------------------------------------------
def test_paging_absolute_offsets_and_server_page_cap(replay_control):
    ctl = replay_control

    async def run():
        sid, final, _ = await start_and_finish(
            ctl, commands=("flood\n", "quit\n"))
        cap = ctl_cfg_page_max(ctl)
        link = make_link(ctl, sid, 100, min(100 + 5 * cap + 37, final))
        lo, hi = link["start"], link["end"]
        # first page defaults to the link start and never exceeds the cap
        r = httpx.get(f"{ctl.base}/replay/{link['token']}/pages", timeout=15)
        assert r.status_code == 200
        page = r.json()
        assert page["offset"] == lo
        span_bytes = page["page_end"] - page["page_start"]
        assert 0 < span_bytes <= cap
        # client may ask for smaller pages; server still enforces its cap
        r = httpx.get(f"{ctl.base}/replay/{link['token']}/pages",
                      params={"max_bytes": 128}, timeout=15)
        assert r.json()["page_end"] - r.json()["page_start"] <= 128
        r = httpx.get(f"{ctl.base}/replay/{link['token']}/pages",
                      params={"max_bytes": 10 ** 9}, timeout=15)
        assert r.json()["page_end"] - r.json()["page_start"] <= cap
        # reads cannot leave the link range: the link end is a valid terminal
        # empty page, anything past it (or before the start) is rejected.
        r = httpx.get(f"{ctl.base}/replay/{link['token']}/pages",
                      params={"offset": hi}, timeout=10)
        assert r.status_code == 200
        terminal = r.json()
        assert terminal["done"] is True and terminal["segments"] == []
        r = httpx.get(f"{ctl.base}/replay/{link['token']}/pages",
                      params={"offset": hi + 1}, timeout=10)
        assert r.status_code == 400
        r = httpx.get(f"{ctl.base}/replay/{link['token']}/pages",
                      params={"offset": lo - 1}, timeout=10)
        assert r.status_code == 400
        # walking every page covers exactly [lo, hi) with monotone offsets
        got = read_all_pages(ctl, link["token"], page_max=512)
        last = got["last"]
        assert last["next_offset"] == hi and last["done"] is True
        covered = sum(s["end"] - s["start"] for s in
                      _all_segments(ctl, link["token"]))
        assert covered == hi - lo

    asyncio.run(run())


def ctl_cfg_page_max(ctl) -> int:
    return Config(home=ctl.home).playback_page_max


def _all_segments(ctl, token: str) -> list[dict]:
    offset = None
    out = []
    limits = httpx.Limits(max_connections=4, max_keepalive_connections=2)
    with httpx.Client(timeout=httpx.Timeout(8.0), trust_env=False,
                      limits=limits) as client:
        while True:
            params = {"max_bytes": 1 << 20} if offset is None else \
                     {"offset": offset, "max_bytes": 1 << 20}
            page = client.get(f"{ctl.base}/replay/{token}/pages",
                              params=params).json()
            out.extend(page["segments"])
            if page["done"]:
                return out
            offset = page["next_offset"]


# ---------------------------------------------------------------------------
# 4. permanent redactions mask bytes on existing and future links, take
#    priority over gaps, survive a control-process change and old cursors
# ---------------------------------------------------------------------------
def test_redaction_is_permanent_and_visible_after_restart(replay_control, tmp_path):
    ctl = replay_control

    async def run():
        sid, final, _live = await start_and_finish(
            ctl, commands=("flood\n", "quit\n"))
        # Derive the redaction target from the *complete* recording itself,
        # since the small live ring does not retain the whole stream.
        baseline = make_link(ctl, sid, 0, final)
        recorded = read_all_pages(ctl, baseline["token"])["bytes"]
        assert len(recorded) == final
        needle = b"BULK "
        pos = recorded.find(needle)
        assert pos >= 0
        red_start, red_end = pos, pos + 200
        # redaction must lie inside the recording
        r = httpx.post(f"{ctl.base}/recordings/{sid}/redactions",
                       auth=auth(ctl), json={"start": red_end, "end": final + 1},
                       timeout=10)
        assert r.status_code == 400
        r = httpx.post(f"{ctl.base}/recordings/{sid}/redactions",
                       auth=auth(ctl),
                       json={"start": red_start, "end": red_end,
                             "note": "sensitive block"}, timeout=10)
        assert r.status_code == 201, r.text
        # overlapping second redaction is allowed
        r = httpx.post(f"{ctl.base}/recordings/{sid}/redactions",
                       auth=auth(ctl),
                       json={"start": red_start + 50, "end": red_end + 50},
                       timeout=10)
        assert r.status_code == 201

        link = make_link(ctl, sid, 0, final)
        # hold an "old" pagination position before restarting the control plane
        old_page = httpx.get(f"{ctl.base}/replay/{link['token']}/pages",
                             params={"offset": red_start - 64}, timeout=15).json()
        assert any(s["type"] == "redaction" and s["start"] <= red_start < s["end"]
                   for s in old_page["segments"])
        read_all_pages(ctl, link["token"])
        all_spans = _all_segments(ctl, link["token"])
        red_spans = [s for s in all_spans if s["type"] == "redaction"]
        assert red_spans, "redaction must be visible on an already-issued link"
        # Structural guarantee: no data span may overlap the redacted range.
        data_overlap = [s for s in all_spans if s["type"] == "data"
                        and s["start"] < red_end and s["end"] > red_start]
        assert not data_overlap, data_overlap
        # the redaction spans together cover the whole requested range
        red_cover = union([(s["start"], s["end"]) for s in red_spans])
        assert all(not (red_start <= o < red_end) or
                   any(a <= o < b for a, b in red_cover)
                   for o in range(red_start, red_end, 37))
        # future links are covered too
        link2 = make_link(ctl, sid, red_start - 10, red_end + 10)
        got2 = read_all_pages(ctl, link2["token"])
        assert "data" not in [s["type"] for s in
                              _all_segments(ctl, link2["token"])
                              if red_start <= s["start"] < red_end]
        assert any(k == "redaction" for k in got2["kinds"])

        # restart the control plane in a brand-new process; state is durable
        ctl.server.should_exit = True
        ctl.thread.join(timeout=10)
        proc2 = ReplayControlProcess(ctl.home)
        proc2.start()
        try:
            r = httpx.get(f"{proc2.base}/recordings/{sid}",
                          auth=proc2.instructor_auth, timeout=10)
            assert r.status_code == 200
            assert len(r.json()["redactions"]) == 2
            # old pagination position still sees the redaction immediately
            page = httpx.get(f"{proc2.base}/replay/{link['token']}/pages",
                             params={"offset": red_start - 64}, timeout=15).json()
            assert any(s["type"] == "redaction" for s in page["segments"])
            spans_after = _all_segments(proc2, link["token"])
            assert not [s for s in spans_after if s["type"] == "data"
                        and s["start"] < red_end and s["end"] > red_start]
        finally:
            proc2.kill()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 5. revoking a link only affects that link; other links keep working
# ---------------------------------------------------------------------------
def test_revoke_only_affects_its_link(replay_control):
    ctl = replay_control

    async def run():
        sid, final, _ = await start_and_finish(ctl)
        a = make_link(ctl, sid, 0, min(128, final), note="A")
        b = make_link(ctl, sid, 0, min(128, final), note="B")
        assert httpx.get(f"{ctl.base}/replay/{a['token']}/pages",
                         timeout=10).status_code == 200
        r = httpx.delete(f"{ctl.base}/replay/{a['token']}", auth=auth(ctl),
                         timeout=10)
        assert r.status_code == 200
        # idempotent
        assert httpx.delete(f"{ctl.base}/replay/{a['token']}",
                            auth=auth(ctl), timeout=10).status_code == 200
        r = httpx.get(f"{ctl.base}/replay/{a['token']}/pages", timeout=10)
        assert r.status_code == 410 and r.json()["detail"]["error"] == "link_revoked"
        # the other link is untouched
        assert httpx.get(f"{ctl.base}/replay/{b['token']}/pages",
                         timeout=10).status_code == 200
        listing = httpx.get(f"{ctl.base}/recordings/{sid}/links",
                            auth=auth(ctl), timeout=10).json()["links"]
        states = {l["note"]: l["state"] for l in listing}
        assert states == {"A": "revoked", "B": "active"}

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 6. cross-process paging: links created by one control process are read via
#    another; every page uses the original absolute offsets
# ---------------------------------------------------------------------------
def test_cross_process_link_and_paging(replay_control):
    ctl = replay_control

    async def run():
        sid, final, full = await start_and_finish(
            ctl, commands=("flood\n", "quit\n"))
        link = make_link(ctl, sid, 0, final)
        token = link["token"]
        ctl.server.should_exit = True
        ctl.thread.join(timeout=10)
        proc2 = ReplayControlProcess(ctl.home)
        proc2.start()
        try:
            got = read_all_pages(proc2, token, page_max=1024)
            assert "gap" not in got["kinds"]
            # complete recording spanning the full original output range
            assert len(got["bytes"]) == final
            assert b"FLOOD 32 lines" in got["bytes"] and b"DONE 0" in got["bytes"]
            assert got["last"]["link_range"] == [0, final]
        finally:
            proc2.kill()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 7. budget eviction: bytes beyond the retention budget are explicit gaps,
#    never skipped and never counted as data
# ---------------------------------------------------------------------------
def test_budget_eviction_becomes_explicit_gap(tmp_path):
    from conftest import ControlHandle, free_port, cleanup_daemons
    import threading
    import uvicorn
    from ptysvc.control import create_app

    home = str(tmp_path / "home")
    os.makedirs(home)
    # Budget well below one flood (~256 KB) but large enough to hold many
    # chunks, so eviction deletes whole segments rather than thrashing.
    cfg = Config(home=home, recording_enabled=True, playback_enabled=True,
                 instructor_user="trainer", instructor_password="coach-secret-123",
                 recording_budget_bytes=64 * 1024, playback_page_max=2048,
                 recording_fsync_interval=0.0,
                 flood_lines=32, flood_bytes=8192)
    app = create_app(cfg)
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port,
                                           log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    ctl = ControlHandle(home=home, port=port, server=server, thread=thread)
    ctl.instructor_auth = ("trainer", "coach-secret-123")
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=0.5).status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.05)
    try:
        async def run():
            sid, final, _ = await start_and_finish(
                ctl, commands=("flood\n", "flood\n", "quit\n"))
            rec = wait_recording(ctl, sid, "complete")["recording"]
            # At most one chunk of bounded overshoot beyond the budget.
            assert rec["bytes_saved"] <= 64 * 1024 + 9000
            assert rec["bytes_saved"] < final
            assert any(g["why"] == "budget_eviction" for g in rec["gaps"])
            link = make_link(ctl, sid, 0, final)
            segments = _all_segments(ctl, link["token"])
            # full coverage with explicit gap spans, page offsets still absolute
            covered = sum(s["end"] - s["start"] for s in segments)
            assert covered == final
            assert any(s["type"] == "gap" for s in segments)
            # gap spans advance the cursor exactly like data (no jumps)
            cursor = 0
            for s in segments:
                assert s["start"] == cursor
                cursor = s["end"]
            assert cursor == final
            # redaction outranks a gap on the same coordinates
            gap = next(s for s in segments if s["type"] == "gap")
            httpx.post(f"{ctl.base}/recordings/{sid}/redactions",
                       auth=auth(ctl),
                       json={"start": gap["start"], "end": gap["end"]},
                       timeout=10).raise_for_status()
            segments2 = _all_segments(ctl, link["token"])
            assert all(s["type"] != "gap" or
                       not (gap["start"] <= s["start"] < gap["end"])
                       for s in segments2)
            assert any(s["type"] == "redaction" and s["start"] == gap["start"]
                       for s in segments2)

        asyncio.run(run())
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        cleanup_daemons(home)


# ---------------------------------------------------------------------------
# 8. storage that cannot keep up creates gaps but never blocks the exercise
# ---------------------------------------------------------------------------
def test_storage_backlog_gaps_never_block(tmp_path):
    from conftest import ControlHandle, free_port, cleanup_daemons
    import threading
    import uvicorn
    from ptysvc.control import create_app

    home = str(tmp_path / "home")
    os.makedirs(home)
    # A small hand-off queue plus an injected storage fault: the worker falls
    # behind and later bytes become explicit gaps, but the event loop and the
    # exercise itself must never block.  Budget is generous so eviction does
    # not confound the storage-gap semantics under test.
    cfg = Config(home=home, recording_enabled=True, playback_enabled=True,
                 instructor_user="trainer", instructor_password="coach-secret-123",
                 recording_queue_bytes=16 * 1024,
                 recording_budget_bytes=64 * 1024 * 1024,
                 recording_fail_after_bytes=8192, playback_page_max=2048,
                 recording_fsync_interval=0.0,
                 flood_lines=32, flood_bytes=8192)
    app = create_app(cfg)
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port,
                                           log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    ctl = ControlHandle(home=home, port=port, server=server, thread=thread)
    ctl.instructor_auth = ("trainer", "coach-secret-123")
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=0.5).status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.05)
    try:
        async def run():
            t0 = time.monotonic()
            sid, final, _ = await start_and_finish(
                ctl, commands=("flood\n", "quit\n"))
            # the exercise itself was not blocked by the failing recorder
            assert time.monotonic() - t0 < 20
            rec = wait_recording(ctl, sid, "complete")["recording"]
            assert rec["bytes_dropped"] > 0
            assert any(g["why"] == "storage_io_error" for g in rec["gaps"])
            link = make_link(ctl, sid, 0, final)
            segments = _all_segments(ctl, link["token"])
            assert sum(s["end"] - s["start"] for s in segments) == final
            assert any(s["type"] == "gap" and s["reason"] == "storage_io_error"
                       for s in segments)

        asyncio.run(run())
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        cleanup_daemons(home)


# ---------------------------------------------------------------------------
# 9. daemon disappearing before the drained-tail confirmation is an
#    interrupted recording, never published as a complete replay
# ---------------------------------------------------------------------------
def test_daemon_death_before_final_marks_interrupted(replay_control):
    ctl = replay_control

    async def run():
        info = http_new_session(ctl)
        sid = info["session_id"]
        owner = await Client.connect(ctl, sid)
        await owner.pump(0.4)
        await owner.call({"type": "claim"}, "claim_result")
        await owner.call(
            {"type": "input", "seq": 0, "gen": 1,
             "data": base64.b64encode(b"flood\n").decode()},
            "input_result", timeout=20)
        await owner.pump(1.0)
        await owner.close()
        state = read_json(Config(home=ctl.home).state_path(sid))
        daemon_pid = state["daemon_pid"]
        # kill the daemon while the exercise is still running, before any
        # final-offset confirmation
        os.kill(daemon_pid, 9)
        time.sleep(0.6)
        # reconnecting restarts the daemon in resume mode (no second exercise)
        r = httpx.get(f"{ctl.base}/sessions/{sid}", timeout=30)
        assert r.status_code == 200
        rec = wait_recording(ctl, sid, "interrupted")["recording"]
        assert rec["publishable"] is False
        assert rec["interrupted_reason"]
        # no link may be issued for an interrupted recording
        r = httpx.post(f"{ctl.base}/recordings/{sid}/links",
                       auth=auth(ctl), json={"start": 0, "end": 10}, timeout=10)
        assert r.status_code == 409
        assert r.json()["detail"]["error"] == "not_publishable"

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 10. playback disabled keeps every original path, and no replay routes exist
# ---------------------------------------------------------------------------
def test_disabled_playback_keeps_original_protocol(tmp_path):
    from conftest import ControlHandle, free_port, cleanup_daemons
    import threading
    import uvicorn
    from ptysvc.control import create_app

    home = str(tmp_path / "home")
    os.makedirs(home)
    cfg = Config(home=home)  # recording/playback both off
    app = create_app(cfg)
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port,
                                           log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    ctl = ControlHandle(home=home, port=port, server=server, thread=thread)
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"http://127.0.0.1:{port}/healthz", timeout=0.5).status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.05)
    try:
        async def run():
            # original session + websocket protocol still works unchanged
            info = http_new_session(ctl)
            sid = info["session_id"]
            ws = await Client.connect(ctl, sid)
            await ws.pump(0.4)
            assert b"READY" in ws.text()
            await ws.close()
            # no recording directory was created for the session
            assert not os.path.exists(Config(home=home).recording_dir(sid))
            # the replay surface is absent
            assert httpx.get(f"{ctl.base}/recordings", timeout=10).status_code == 404

        asyncio.run(run())
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        cleanup_daemons(home)
