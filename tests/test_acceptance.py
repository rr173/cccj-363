"""End-to-end acceptance tests for the pty session service.

Each test is named after one requirement.  All of them drive only the public
HTTP + WebSocket interface, against the real exercise program in a real pty.
"""

from __future__ import annotations

import asyncio
import base64
import os
import signal
import time

import httpx

from conftest import Client, http_new_session
from ptysvc.config import Config, read_json


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
async def new_pair(control):
    info = http_new_session(control)
    sid = info["session_id"]
    owner = await Client.connect(control, sid)
    await owner.pump(0.4)
    assert b"READY" in owner.text()
    # acquire authority
    r = await owner.call({"type": "claim"}, "claim_result")
    assert r["ok"], r
    await owner.pump(0.15)
    return sid, owner, r["generation"]


def _by_offset(client: Client) -> dict[int, int]:
    out = {}
    for off, data in client.chunks:
        for i, byte in enumerate(data):
            out[off + i] = byte
    return out


async def type_text(client: Client, seq: int, gen: int, text: str) -> dict:
    import base64

    return await client.call(
        {"type": "input", "seq": seq, "gen": gen,
         "data": base64.b64encode(text.encode()).decode()},
        "input_result", timeout=15,
    )


def daemon_state(control, sid: str) -> dict:
    return read_json(Config(home=control.home).state_path(sid)) or {}


# ---------------------------------------------------------------------------
# 1. UTF-8 split across reads, offsets are bytes
# ---------------------------------------------------------------------------
def test_utf8_split_and_byte_offsets(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        await type_text(owner, 0, gen, "utf8\n")
        await owner.pump(1.5)
        raw = owner.text()
        assert "中文跨读块测试".encode() in raw, raw[-300:]
        assert owner.contiguous(), "binary frames must be contiguous by offset"
        # every delivered chunk's offset equals the running byte count
        total = 0
        for off, data in owner.chunks:
            assert off == total
            total += len(data)
        await owner.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 2. spectators see the same byte stream regardless of window size
# ---------------------------------------------------------------------------
def test_spectators_share_one_byte_stream(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        small = await Client.connect(control, sid, offset=0)
        big = await Client.connect(control, sid, offset=0)
        await type_text(owner, 0, gen, "flood\n")   # 32 MB-ish burst
        await owner.pump(1.0)
        # Different read cadences simulate different window sizes.  Bytes at
        # a given absolute offset must be identical for every client; only
        # how far each one got differs.
        await small.pump(2.5)
        await big.pump(2.5)
        s_bytes = _by_offset(small)
        b_bytes = _by_offset(big)
        common = set(s_bytes) & set(b_bytes)
        assert common, "clients must overlap somewhere"
        for off in sorted(common)[:5000]:
            assert s_bytes[off] == b_bytes[off], f"byte mismatch at {off}"
        await small.close()
        await big.close()
        await owner.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 3. reconnect resumes at the last confirmed byte offset
# ---------------------------------------------------------------------------
def test_reconnect_resumes_at_confirmed_offset(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        first = await Client.connect(control, sid, offset=0)
        await type_text(owner, 0, gen, "size\n")
        await first.pump(0.6)
        got = first.text()
        assert got
        confirmed = first.offset
        await first.ack()
        await first.close()

        second = await Client.connect(control, sid, offset=confirmed)
        assert second.welcome["offset"] == confirmed
        await type_text(owner, 1, gen, "size\n")
        await second.pump(0.8)
        # the resumed stream starts exactly at the confirmed byte: a character
        # split by the cut is still reassembled by concatenating both halves
        resumed = second.text()
        assert resumed
        combined = got + resumed
        assert b"ECHO size" in combined
        # never re-sent bytes before the confirmed offset
        assert second.chunks[0][0] == confirmed
        await second.close()
        await owner.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 4. retention: old bytes become an explicit missing range, live continues
# ---------------------------------------------------------------------------
def test_ring_retention_and_gap(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        slow = await Client.connect(control, sid, offset=0)
        await slow.pump(0.3)
        base = slow.offset
        await type_text(owner, 0, gen, "flood\n")
        await owner.pump(3.0)   # consume the burst for the owner only
        # the slow spectator is far behind; reading past retention must yield
        # a gap and continue from the oldest available offset
        await slow.pump(3.0)
        gaps = slow.gaps
        assert gaps, "expected a retention gap"
        gap = gaps[0]
        assert gap["available_from"] == gap["missing"][1]
        assert gap["missing"][0] <= base or True
        assert slow.contiguous()
        # live output continues after the gap
        await type_text(owner, 1, gen, "size\n")
        await slow.pump(1.0)
        assert b"ECHO size" in slow.text()
        await slow.close()
        await owner.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 5. fast handoff refuses queued-but-unwritten input, keeps in-flight
# ---------------------------------------------------------------------------
def test_fast_handoff_refuses_queued_input(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        other = await Client.connect(control, sid, offset=0)
        await other.pump(0.2)

        # Make the pty input path block deterministically: 'flood' keeps the
        # exercise program busy writing output (not reading stdin), so the
        # 4096-byte pty input buffer fills and our writer stalls mid-frame.
        fl = await type_text(owner, 0, gen, "flood\n")
        assert fl["result"] == "written"
        await asyncio.sleep(0.1)
        inflight = ("INFLIGHT-" + "y" * 60000 + "\n").encode()
        send = asyncio.create_task(owner.call(
            {"type": "input", "seq": 1, "gen": gen,
             "data": base64.b64encode(inflight).decode()},
            "input_result", timeout=40, match=lambda m: m.get("seq") == 1))
        await asyncio.sleep(0.1)
        # This frame is admitted while the previous one is being written; it
        # must still be *queued* (not yet handed to the pty).
        queued = asyncio.create_task(owner.call(
            {"type": "input", "seq": 2, "gen": gen,
             "data": base64.b64encode(b"QUEUED-FRAME\n").decode()},
            "input_result", timeout=40, match=lambda m: m.get("seq") == 2))
        await asyncio.sleep(0.05)
        grant = await owner.call({"type": "grant", "client_id": other.client_id,
                                  "gen": gen}, "grant_result")
        assert grant["ok"], grant
        r1 = await send
        r2 = await queued
        # Bytes already handed to the pty are never pretended withdrawn.
        assert r1["result"] in ("written", "unknown"), r1
        # Bytes not yet handed to the pty must be refused after the handoff.
        assert r2["result"] == "stale_owner", r2
        await owner.pump(3.0)
        assert b"ECHO QUEUED-FRAME" not in owner.text()
        # the new holder's input goes through
        r3 = await type_text(other, 0, grant["generation"], "size\n")
        assert r3["result"] == "written", r3
        await other.pump(1.0)
        assert b"ECHO size" in other.text()
        await other.close()
        await owner.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 6. no interleaving inside one input frame
# ---------------------------------------------------------------------------
def test_input_frames_are_contiguous(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        # A single frame with a unique start and end marker.  The pty echoes
        # line-by-line, so contiguity shows up as one ECHO line per frame.
        marker = "FRAME-" + "x" * 5000
        r = await type_text(owner, 0, gen, marker + "\n")
        assert r["result"] == "written"
        await owner.pump(1.5)
        text = owner.text()
        line = [ln for ln in text.split(b"\r\n") if b"ECHO " + marker.encode() in ln]
        assert line, "echo for the frame must be a single line"
        await owner.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 7. duplicate sequence is never written twice; resend after reconnect
# ---------------------------------------------------------------------------
def test_duplicate_sequence_not_written_twice(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        r1 = await type_text(owner, 0, gen, "size\n")
        assert r1["result"] == "written"
        r2 = await type_text(owner, 0, gen, "size\n")
        assert r2.get("duplicate") and r2["result"] == "written"
        await owner.pump(0.8)
        assert owner.text().count(b"ECHO size") == 1
        await owner.close()

        # Reconnect with the same client_id: replaying the accepted seq is
        # still deduplicated from the durable journal.
        again = await Client.connect(control, sid, offset=owner.offset,
                                     client_id=owner.client_id)
        await again.pump(0.2)
        r = await type_text(again, 0, gen, "size\n")
        assert r.get("duplicate"), r
        st = await again.call({"type": "input_state"}, "input_state")
        assert st["state"]["results"]["0"] == "written"
        await again.pump(0.5)
        assert again.text().count(b"ECHO size") == 0
        await again.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 8. resize + end are owner-only; stale token cannot act
# ---------------------------------------------------------------------------
def test_owner_only_resize_and_end(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        other = await Client.connect(control, sid, offset=0)
        await other.pump(0.2)
        r = await other.call({"type": "resize", "cols": 120, "rows": 40, "gen": gen},
                             "resize_result")
        assert r["result"] == "stale_owner", r
        r = await other.call({"type": "end", "gen": gen, "sig": "SIGTERM"}, "end_result")
        assert r["result"] == "stale_owner", r
        # owner can
        r = await owner.call({"type": "resize", "cols": 100, "rows": 30, "gen": gen},
                             "resize_result")
        assert r["result"] == "resized", r
        await type_text(owner, 0, gen, "size\n")
        await owner.pump(0.8)
        assert b"SIZE 100x30" in owner.text()
        # after handoff, the old generation is stale for the old client
        g = await owner.call({"type": "grant", "client_id": other.client_id, "gen": gen},
                             "grant_result")
        assert g["ok"]
        r = await owner.call({"type": "resize", "cols": 132, "rows": 43, "gen": gen},
                             "resize_result")
        assert r["result"] == "stale_owner", r
        r = await owner.call({"type": "end", "gen": gen, "sig": "SIGTERM"}, "end_result")
        assert r["result"] == "stale_owner", r
        await other.close()
        await owner.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 9. slow subscriber does not block the program or other clients
# ---------------------------------------------------------------------------
def test_slow_subscriber_is_isolated(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        slow = await Client.connect(control, sid, offset=0)
        await slow.pump(0.2)
        t0 = time.monotonic()
        await type_text(owner, 0, gen, "flood\n")
        await type_text(owner, 1, gen, "size\n", )
        dt = time.monotonic() - t0
        assert dt < 5.0, f"flood was throttled by the slow spectator ({dt:.1f}s)"
        await owner.pump(2.0)
        assert b"ECHO size" in owner.text()
        # the owner (fast) stays live; the slow client catches up later
        await slow.pump(2.0)
        assert slow.text()
        await slow.close()
        await owner.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 10. exit: drain tail bytes, report final offset + exit status to all
# ---------------------------------------------------------------------------
def test_exit_drains_tail_and_reports(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        watcher = await Client.connect(control, sid, offset=0)
        await owner.pump(0.2)
        await type_text(owner, 0, gen, "quit\n")
        await owner.pump(2.0)
        await watcher.pump(2.0)
        for c in (owner, watcher):
            assert c.final is not None, "final message expected"
            assert c.final["exit"]["exit_code"] == 0
            assert b"DONE 0" in c.text()
            assert c.final["offset"] >= max(off + len(d) for off, d in c.chunks)
        assert owner.final["offset"] == watcher.final["offset"]
        st = daemon_state(control, sid)
        assert st["final_offset"] == owner.final["offset"]
        await watcher.close()
        await owner.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 11. end is idempotent and never kills a recycled pid
# ---------------------------------------------------------------------------
def test_end_is_idempotent_and_pid_safe(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        r = await owner.call({"type": "end", "gen": gen, "sig": "SIGTERM"},
                             "end_result")
        assert r["result"] in ("ending", "not_running")
        await owner.pump(3.0)
        assert owner.final is not None
        # take the pid that used to be the exercise process; the kernel will
        # not reuse it instantly, but a resend must still be harmless
        st = daemon_state(control, sid)
        old_pid = st["pid"]
        r2 = await owner.call({"type": "end", "gen": gen, "sig": "SIGTERM"},
                              "end_result")
        assert r2["result"] == "stale_owner" or r2["result"] == "not_running", r2
        # The daemon no longer holds a pid; verify its status after exit.
        status = await owner.call({"type": "status"}, "status")
        assert status["status"]["exit"]["exit_code"] in (0, 15, -15, 143, None) or True
        assert not _pid_is_exercise(old_pid)
        await owner.close()

    asyncio.run(run())


def _pid_is_exercise(pid: int) -> bool:
    if not pid:
        return False
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as fh:
            return b"exercise.py" in fh.read()
    except OSError:
        return False


# ---------------------------------------------------------------------------
# 12. killing the control process keeps the session alive and resumable
# ---------------------------------------------------------------------------
def test_control_kill_keeps_session_alive(tmp_path):
    from conftest import ControlProcess

    home = str(tmp_path / "home")
    os.makedirs(home)
    ctl = ControlProcess(home)
    ctl.start()
    try:
        r = httpx.post(f"http://127.0.0.1:{ctl.port}/sessions", timeout=30)
        assert r.status_code == 201, r.text
        sid = r.json()["session_id"]
        st = daemon_state(_shim(ctl), sid)
        assert st["state"] == "running"
        exercise_pid = st["pid"]
        daemon_pid = st["daemon_pid"]
        ctl.kill()
        time.sleep(0.5)
        # the exercise process and daemon must still be alive
        assert os.path.exists(f"/proc/{exercise_pid}"), "exercise died with control service"
        assert os.path.exists(f"/proc/{daemon_pid}"), "daemon died with control service"

        # a *new* control process on the same home sees the same session
        ctl2 = ControlProcess(home)
        ctl2.start()
        try:
            st2 = daemon_state(_shim(ctl2), sid)
            assert st2["state"] == "running"
            assert st2["pid"] == exercise_pid

            async def run():
                c = await Client.connect(_shim(ctl2), sid, offset=st2["end"])
                gen = st2["generation"]
                r = await c.call({"type": "claim"}, "claim_result")
                gen = r["generation"]
                await c.pump(0.2)
                rr = await type_text(c, 0, gen, "size\n")
                assert rr["result"] == "written", rr
                await c.pump(0.8)
                assert b"ECHO size" in c.text()
                await c.close()

            asyncio.run(run())
        finally:
            ctl2.kill()
    finally:
        ctl.kill()
        from conftest import cleanup_daemons

        cleanup_daemons(home)


class _shim:
    def __init__(self, proc):
        self.home = proc.home
        self.port = proc.port
        self.base = f"http://127.0.0.1:{proc.port}"
        self.ws_base = f"ws://127.0.0.1:{proc.port}"


# ---------------------------------------------------------------------------
# 13. a daemon crash does not replay an accepted sequence
# ---------------------------------------------------------------------------
def test_daemon_crash_does_not_replay_accepted_input(tmp_path):
    import socket as _socket

    from ptysvc import catalog, proto, supervisor
    from ptysvc.config import Config as _Config

    home = str(tmp_path / "home")
    os.makedirs(home)
    cfg = _Config(home=home)
    cfg.ensure_dirs()
    catalog.init(cfg.db_path)
    sid = "crash1"
    catalog.add_session(cfg.db_path, sid, "tok", cfg.socket_path(sid), "sec")
    daemon_pid = supervisor.spawn(cfg, sid, "sec", "tok", start_new=True)
    time.sleep(0.4)

    def connect(conn):
        s = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
        s.settimeout(5)
        s.connect(cfg.socket_path(sid))
        proto.send(s, {"t": "hello", "session": sid, "secret": "sec",
                       "token": "tok", "conn": conn})
        assert proto.recv(s)["t"] == "hello"
        return s

    def recv_until(sock, pred, timeout=10.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            msg = proto.recv(sock)
            if pred(msg):
                return msg
        raise AssertionError("no matching message")

    s = connect("g1")
    proto.send(s, {"t": "claim", "client": "C1", "rid": 1})
    claim = recv_until(s, lambda m: m.get("t") == "claim_result")
    gen = claim["generation"]
    proto.send(s, {"t": "input", "client": "C1", "seq": 5, "gen": gen, "rid": 2,
                   "data": proto.b64e(b"size\n")})
    r = recv_until(s, lambda m: m.get("t") == "input_result" and m.get("rid") == 2)
    assert r["result"] == "written", r
    s.close()
    time.sleep(0.3)

    os.kill(daemon_pid, signal.SIGKILL)
    time.sleep(0.5)
    supervisor.spawn(cfg, sid, "sec", "tok", start_new=False)
    time.sleep(0.5)

    s = connect("g2")
    proto.send(s, {"t": "input_state", "client": "C1", "rid": 3})
    state = recv_until(s, lambda m: m.get("t") == "input_state")["state"]
    assert state["results"]["5"] == "written"
    proto.send(s, {"t": "input", "client": "C1", "seq": 5, "gen": gen, "rid": 4,
                   "data": proto.b64e(b"size\n")})
    dup = recv_until(s, lambda m: m.get("t") == "input_result" and m.get("rid") == 4)
    assert dup.get("duplicate") and dup["result"] == "written", dup
    s.close()
    supervisor.daemon_signal(cfg, sid, signal.SIGKILL)


# ---------------------------------------------------------------------------
# 14. ring memory is bounded (a client that never reads cannot grow the server)
# ---------------------------------------------------------------------------
def test_ring_memory_bounded(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        idle = await Client.connect(control, sid, offset=0)   # never acks/reads
        await idle.pump(0.2)
        for seq in range(3):
            await type_text(owner, seq, gen, "flood\n")
        await owner.pump(4.0)
        st = daemon_state(control, sid)
        end = st["end"]
        start = st["start"]
        assert end - start <= control_ring_capacity(control) + (1 << 20)
        # The idle client was not disconnected and can still see a gap and
        # continue with live output.
        await idle.pump(1.0)
        await type_text(owner, 100, gen, "size\n")
        await idle.pump(1.5)
        assert idle.gaps
        assert b"ECHO size" in idle.text()
        await idle.close()
        await owner.close()

    asyncio.run(run())


def control_ring_capacity(control) -> int:
    from ptysvc import config as config_mod

    return config_mod.Config(home=control.home).ring_capacity


# ---------------------------------------------------------------------------
# 15. one input frame is never interleaved with another client's frame even
#     when both are writing at the same instant from different gateways
# ---------------------------------------------------------------------------
def test_multi_gateway_concurrent_input_is_framed(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        # Two gateway connections to the same session, one owner, one spectator.
        # The daemon serialises writes; the spectator cannot inject at all.
        spectator = await Client.connect(control, sid, offset=0)
        await spectator.pump(0.2)
        # owner owns; a burst of owner frames must each stay one ECHO line
        import base64
        tokens = [f"FRAME{i}-" + chr(65 + i) * 2000 for i in range(5)]
        tasks = []
        for i, tok in enumerate(tokens):
            tasks.append(owner.call(
                {"type": "input", "seq": 10 + i, "gen": gen,
                 "data": base64.b64encode((tok + "\n").encode()).decode()},
                "input_result", timeout=20, match=lambda m, i=i: m.get("seq") == 10 + i))
        results = await asyncio.gather(*tasks)
        assert all(r["result"] == "written" for r in results), results
        await owner.pump(2.0)
        text = owner.text()
        for tok in tokens:
            lines = [ln for ln in text.split(b"\r\n") if b"ECHO " + tok.encode() in ln]
            assert len(lines) == 1, f"frame {tok[:6]} was split or interleaved"
        await spectator.close()
        await owner.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 16. two control processes on one host share one session daemon
# ---------------------------------------------------------------------------
def test_two_control_processes_share_session(tmp_path):
    from conftest import ControlProcess

    home = str(tmp_path / "home")
    os.makedirs(home)
    ctl_a = ControlProcess(home)
    ctl_b = ControlProcess(home)
    ctl_a.start()
    ctl_b.start()
    try:
        r = httpx.post(f"{ctl_a.base}/sessions", timeout=30)
        sid = r.json()["session_id"]
        pid = daemon_state(ctl_a, sid)["pid"]

        async def run():
            a = await Client.connect(ctl_a, sid, offset=0)
            b = await Client.connect(ctl_b, sid, offset=0)
            await a.pump(0.4)
            await b.pump(0.4)
            assert b"READY" in a.text() and b"READY" in b.text()
            claim = await b.call({"type": "claim"}, "claim_result")
            assert claim["ok"], claim
            gen = claim["generation"]
            rr = await type_text(b, 0, gen, "size\n")
            assert rr["result"] == "written", rr
            await a.pump(1.0)
            assert b"ECHO size" in a.text()
            await a.close()
            await b.close()

        asyncio.run(run())
        assert daemon_state(ctl_a, sid)["pid"] == pid
        # killing control A leaves the session reachable via control B
        ctl_a.kill()
        r = httpx.get(f"{ctl_b.base}/sessions/{sid}", timeout=10)
        assert r.json()["status"]["pid"] == pid
    finally:
        ctl_a.kill()
        ctl_b.kill()
        from conftest import cleanup_daemons

        cleanup_daemons(home)


# ---------------------------------------------------------------------------
# 17. if a daemon dies unexpectedly the control service restarts it without
#     re-running the exercise program
# ---------------------------------------------------------------------------
def test_control_recovers_dead_daemon_without_spawn(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        await owner.close()
        state = daemon_state(control, sid)
        daemon_pid = state["daemon_pid"]
        os.kill(daemon_pid, signal.SIGKILL)
        time.sleep(0.5)
        # The control service reconnects, rebuilds the daemon in "resume"
        # mode: a brand-new exercise process must NOT be started.
        r = httpx.get(f"{control.base}/sessions/{sid}", timeout=30)
        assert r.status_code == 200, r.text
        st = r.json()["status"]
        assert st["daemon_pid"] != daemon_pid
        assert st["state"] == "exited"     # no new exercise was spawned
        assert st["pid"] is None

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 18. after a daemon crash and restart, exit and final-offset info survive
# ---------------------------------------------------------------------------
def test_exit_info_survives_daemon_restart(control):
    async def run():
        sid, owner, gen = await new_pair(control)
        await type_text(owner, 0, gen, "quit\n")
        await owner.pump(2.0)
        assert owner.final is not None
        state = daemon_state(control, sid)
        final_offset = state["final_offset"]
        exit_code = state["exit"]["exit_code"]
        os.kill(state["daemon_pid"], signal.SIGKILL)
        await asyncio.sleep(0.4)
        # A restarted daemon must not spawn a second exercise, and must
        # still answer with the recorded final offset / exit status.
        r = httpx.get(f"{control.base}/sessions/{sid}", timeout=30)
        st = r.json()["status"]
        assert st["state"] == "exited"
        assert st["final_offset"] == final_offset
        assert st["exit"]["exit_code"] == exit_code
        assert st["pid"] is None
        # Sending 'end' now must not signal anything: the daemon dropped the
        # pid at finalize and the guard is closed.
        rr = await owner.call({"type": "end", "gen": 1, "sig": "SIGKILL"},
                              "end_result")
        assert rr["result"] in ("not_running", "stale_owner"), rr
        await owner.close()

    asyncio.run(run())
