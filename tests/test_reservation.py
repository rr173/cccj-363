"""End-to-end acceptance tests for practice-seat reservations.

They drive only the public HTTP (+ WebSocket) interface, against the real
exercise program in a real PTY, including multiple control processes and
SIGKILL recovery.
"""

from __future__ import annotations

import asyncio
import os
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

from conftest import Client, SeatControlProcess
from ptysvc import reservation
from ptysvc.config import Config, read_json


# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------
def enroll(ctl, request_no: str) -> dict:
    r = httpx.post(f"{ctl.base}/tickets", json={"request_no": request_no}, timeout=15)
    assert r.status_code == 201, r.text
    return r.json()


def ticket(ctl, request_no: str) -> dict:
    r = httpx.get(f"{ctl.base}/tickets/{request_no}", timeout=10)
    assert r.status_code == 200, r.text
    return r.json()


def claim(ctl, request_no: str, timeout: float = 30.0) -> httpx.Response:
    return httpx.post(f"{ctl.base}/tickets/{request_no}/claim", timeout=timeout)


def cancel(ctl, request_no: str) -> httpx.Response:
    return httpx.post(f"{ctl.base}/tickets/{request_no}/cancel", timeout=10)


def wait_state(ctl, request_no: str, state: str, timeout: float = 10.0) -> dict:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        last = ticket(ctl, request_no)
        if last["state"] == state:
            return last
        time.sleep(0.05)
    raise AssertionError(f"ticket {request_no} did not reach {state}; last={last}")


def daemon_state(ctl, sid: str) -> dict:
    return read_json(Config(home=ctl.home).state_path(sid)) or {}


# ---------------------------------------------------------------------------
# 1. enrolment is idempotent and keeps server-side queue order
# ---------------------------------------------------------------------------
def test_enroll_idempotent_and_queue_order(seat_control):
    ctl = seat_control
    first = enroll(ctl, "stu-1")
    assert first["state"] == "ready"           # the only seat is free -> assigned
    assert first["deadline"] is not None
    assert first["seconds_remaining"] > 0
    second = enroll(ctl, "stu-2")
    assert second["state"] == "waiting"
    assert second["deadline"] is None          # waiting tickets have no deadline
    # repeated enrolment returns the original ticket, never a new position
    again = enroll(ctl, "stu-1")
    assert again["ticket_id"] == first["ticket_id"]
    assert again["position"] == first["position"]
    assert again["state"] == first["state"]
    again2 = enroll(ctl, "stu-2")
    assert again2["ticket_id"] == second["ticket_id"]
    assert again2["position"] == 2
    r = httpx.post(f"{ctl.base}/tickets", json={}, timeout=10)
    assert r.status_code == 400
    r = httpx.get(f"{ctl.base}/tickets/nobody", timeout=10)
    assert r.status_code == 404


# ---------------------------------------------------------------------------
# 2. ready ticket exposes a deadline; waiting and ready can be cancelled,
#    later states cannot; cancelling ready advances the queue
# ---------------------------------------------------------------------------
def test_cancel_rules_and_promotion(seat_control):
    ctl = seat_control
    a = enroll(ctl, "a")
    b = enroll(ctl, "b")
    c = enroll(ctl, "c")
    assert a["state"] == "ready"
    assert b["state"] == "waiting" and c["state"] == "waiting"
    # cancel the waiting head-of-queue
    r = cancel(ctl, "b")
    assert r.status_code == 200 and r.json()["state"] == "cancelled"
    # idempotent
    assert cancel(ctl, "b").json()["state"] == "cancelled"
    # cancelling the ready ticket frees the seat for the next *waiting* one
    assert cancel(ctl, "a").json()["state"] == "cancelled"
    c_view = wait_state(ctl, "c", "ready")
    assert c_view["deadline"] is not None
    # a cancelled ticket can neither claim nor be cancelled into another state
    assert claim(ctl, "a").status_code == 409
    assert cancel(ctl, "a").status_code == 200  # stays cancelled, no error


# ---------------------------------------------------------------------------
# 3. full lifecycle: claim starts exactly one exercise, resend is idempotent,
#    natural exit drains the tail and releases the seat to the next student
# ---------------------------------------------------------------------------
def test_claim_starts_one_session_and_exit_releases_seat(seat_control):
    ctl = seat_control
    a = enroll(ctl, "alpha")
    b = enroll(ctl, "beta")
    assert a["state"] == "ready" and b["state"] == "waiting"

    r1 = claim(ctl, "alpha")
    assert r1.status_code == 200, r1.text
    body1 = r1.json()
    assert body1["state"] == "running"
    sid = body1["session_id"]
    assert sid and body1["ws_url"] == f"/ws/{sid}"

    # resending the claim must not start a second exercise
    r2 = claim(ctl, "alpha")
    assert r2.status_code == 200
    body2 = r2.json()
    assert body2["state"] == "running"
    assert body2["session_id"] == sid

    # the existing WebSocket protocol on the allocated session is unchanged
    async def run():
        owner = await Client.connect(ctl, sid)
        await owner.pump(0.4)
        assert b"READY" in owner.text()
        res = await owner.call({"type": "claim"}, "claim_result")
        assert res["ok"], res
        import base64

        await owner.call(
            {"type": "input", "seq": 0, "gen": res["generation"],
             "data": base64.b64encode(b"size\n").decode()},
            "input_result", timeout=15)
        await owner.pump(0.8)
        assert b"ECHO size" in owner.text()
        # normal exit via the exercise's own quit command
        await owner.call(
            {"type": "input", "seq": 1, "gen": res["generation"],
             "data": base64.b64encode(b"quit\n").decode()},
            "input_result", timeout=15)
        await owner.pump(2.0)
        assert owner.final is not None
        assert owner.final["exit"]["exit_code"] == 0
        await owner.close()

    asyncio.run(run())

    # alpha is finished; beta gets the seat without anyone polling beta
    beta = wait_state(ctl, "beta", "ready", timeout=8.0)
    assert beta["deadline"] is not None
    alpha = ticket(ctl, "alpha")
    assert alpha["state"] == "finished"
    occ = httpx.get(f"{ctl.base}/healthz", timeout=10).json()["seats"]
    assert occ["seats_used"] == 1 and occ["waiting"] == 0


# ---------------------------------------------------------------------------
# 4. expired ready tickets lose the seat; the seat passes to the queue head
#    even when nobody is polling
# ---------------------------------------------------------------------------
def test_expired_ticket_releases_to_next_in_queue(tmp_path):
    # Dedicated home with a short claim timeout so expiry is observable.
    home = str(tmp_path / "home")
    os.makedirs(home)
    ctl = SeatControlProcess(home, seat_count=1, claim_timeout=1.5,
                             sweep_interval=0.1)
    ctl.start()
    try:
        first = enroll(ctl, "exp-1")
        waiter = enroll(ctl, "exp-2")
        assert first["state"] == "ready" and waiter["state"] == "waiting"
        deadline = ticket(ctl, "exp-1")["deadline"]
        # let the server-side sweeper expire it (no client polling the ticket)
        promoted = wait_state(ctl, "exp-2", "ready", timeout=8.0)
        assert promoted["state"] == "ready"
        expired = ticket(ctl, "exp-1")
        assert expired["state"] == "expired"
        assert expired["deadline"] == deadline
        # an expired ticket can no longer start anything
        r = claim(ctl, "exp-1")
        assert r.status_code == 409 and r.json()["detail"]["error"] == "expired"
        # the promoted waiter can now claim and run
        ok = claim(ctl, "exp-2")
        assert ok.status_code == 200 and ok.json()["state"] == "running"
        assert ok.json()["session_id"]
    finally:
        ctl.kill()
        from conftest import cleanup_daemons

        cleanup_daemons(home)


# ---------------------------------------------------------------------------
# 5. two control processes race for the last free seat: exactly one wins
# ---------------------------------------------------------------------------
def test_two_control_processes_race_last_seat(tmp_path):
    home = str(tmp_path / "home")
    os.makedirs(home)
    ctl_a = SeatControlProcess(home, seat_count=1)
    ctl_b = SeatControlProcess(home, seat_count=1)
    ctl_a.start()
    ctl_b.start()
    try:
        # occupy the single seat first, with a queue behind it
        enroll(ctl_a, "holder")
        holder = claim(ctl_a, "holder")
        assert holder.json()["state"] == "running"
        enroll(ctl_a, "q1")
        enroll(ctl_b, "q2")
        # both processes must agree on the queue while the seat is occupied
        assert ticket(ctl_a, "q1")["state"] == "waiting"
        assert ticket(ctl_b, "q2")["state"] == "waiting"

        # free the seat through process A; both sweepers race to promote.
        sid = holder.json()["session_id"]
        r = httpx.delete(f"{ctl_a.base}/sessions/{sid}", timeout=15)
        assert r.status_code == 200
        # q1 is ahead in enrolment order; it must get the seat exactly once
        q1 = wait_state(ctl_a, "q1", "ready", timeout=8.0)
        assert q1["state"] == "ready"
        # q2 is still waiting: the seat was never handed out twice
        time.sleep(0.5)
        assert ticket(ctl_b, "q2")["state"] == "waiting"
        occ = httpx.get(f"{ctl_b.base}/healthz", timeout=10).json()["seats"]
        assert occ["seat_count"] == 1 and occ["seats_used"] == 1

        # now claim through the *other* process and confirm one session only
        claimed = claim(ctl_b, "q1")
        assert claimed.status_code == 200
        assert claimed.json()["state"] == "running"
        new_sid = claimed.json()["session_id"]
        assert new_sid != sid
        # repeated claim via process A returns the same session, no duplicate
        again = claim(ctl_a, "q1")
        assert again.json()["session_id"] == new_sid
        assert again.json()["state"] == "running"
    finally:
        ctl_a.kill()
        ctl_b.kill()
        from conftest import cleanup_daemons

        cleanup_daemons(home)


# ---------------------------------------------------------------------------
# 6. the last free seat is claimed through two processes at the same instant
#    the holder releases it: exactly one session starts, no double allocation
# ---------------------------------------------------------------------------
def test_concurrent_claims_on_last_seat_single_winner(tmp_path):
    home = str(tmp_path / "home")
    os.makedirs(home)
    ctl_a = SeatControlProcess(home, seat_count=1, claim_timeout=30.0)
    ctl_b = SeatControlProcess(home, seat_count=1, claim_timeout=30.0)
    ctl_a.start()
    ctl_b.start()
    try:
        # holder occupies the only seat; r1 waits behind it
        enroll(ctl_a, "hold")
        hold = claim(ctl_a, "hold")
        enroll(ctl_a, "r1")
        assert ticket(ctl_b, "r1")["state"] == "waiting"
        held_sid = hold.json()["session_id"]

        def free_seat():
            httpx.delete(f"{ctl_a.base}/sessions/{held_sid}", timeout=15)

        def claim_with_retry(ctl):
            # The seat-free and the promotion are separate transactions; a
            # claim arriving in the gap legitimately gets 409 not_ready, so a
            # real client retries until the queue has advanced.
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                r = claim(ctl, "r1")
                if r.status_code != 409 or r.json()["detail"]["error"] != "not_ready":
                    return r
                time.sleep(0.05)
            return r

        # Release and both claims fire together.  Whichever process serves
        # first, the durable state machine guarantees a single transition and
        # a single exercise session for the one ticket.
        with ThreadPoolExecutor(max_workers=3) as pool:
            f_free = pool.submit(free_seat)
            f_a = pool.submit(claim_with_retry, ctl_a)
            f_b = pool.submit(claim_with_retry, ctl_b)
            f_free.result()
            r_a, r_b = f_a.result(), f_b.result()
        # both requests target the same ticket: neither may error, and both
        # must agree on the single session id once the start completes
        assert r_a.status_code == 200 and r_b.status_code == 200, (r_a.text, r_b.text)
        final = wait_state(ctl_a, "r1", "running", timeout=12.0)
        sid = final["session_id"]
        for r in (r_a, r_b):
            body = r.json()
            assert body["session_id"] in (None, sid), body
        # only one exercise occupies the seat
        occ = httpx.get(f"{ctl_a.base}/healthz", timeout=10).json()["seats"]
        assert occ["seats_used"] == 1 and occ["seat_count"] == 1
        # the single running session is reachable via both control processes
        live = httpx.get(f"{ctl_b.base}/sessions/{sid}", timeout=15)
        assert live.status_code == 200 and live.json()["status"]["state"] == "running"
    finally:
        ctl_a.kill()
        ctl_b.kill()
        from conftest import cleanup_daemons

        cleanup_daemons(home)


# ---------------------------------------------------------------------------
# 7. control process SIGKILLed between claim and readiness: the recovered
#    process continues the same ticket, the exercise is not started twice,
#    and the seat never sticks forever
# ---------------------------------------------------------------------------
def test_recovery_after_control_kill_during_start(tmp_path):
    home = str(tmp_path / "home")
    os.makedirs(home)
    # short grace so the restarted process reconciles the stuck ticket quickly
    ctl = SeatControlProcess(home, seat_count=1, starting_grace=2.0,
                             sweep_interval=0.1)
    ctl.start()
    try:
        enroll(ctl, "victim")
        r = claim(ctl, "victim")
        assert r.status_code == 200
        sid = r.json()["session_id"]
        assert sid
        # the exercise really started before we kill the control process
        st = daemon_state(ctl, sid)
        exercise_pid = st["pid"]
        assert exercise_pid and os.path.exists(f"/proc/{exercise_pid}")
        ctl.kill()
        time.sleep(0.4)
        # the exercise outlives the control process
        assert os.path.exists(f"/proc/{exercise_pid}")

        ctl2 = SeatControlProcess(home, seat_count=1, starting_grace=2.0,
                                  sweep_interval=0.1)
        ctl2.start()
        try:
            # recovery reconciles the stuck 'starting' ticket onto the SAME
            # session without spawning a second exercise
            view = wait_state(ctl2, "victim", "running", timeout=12.0)
            assert view["session_id"] == sid
            st2 = daemon_state(ctl2, sid)
            assert st2["pid"] == exercise_pid  # same process object
            # resend is still idempotent: same session id, no second start
            again = claim(ctl2, "victim").json()
            assert again["session_id"] == sid and again["state"] == "running"

            # the seat is still occupied (one ticket), and the WS protocol works
            async def run():
                c = await Client.connect(ctl2, sid)
                await c.pump(0.4)
                assert b"READY" in c.text()
                await c.close()

            asyncio.run(run())

            # ending the exercise frees the seat and the queue can advance
            enroll(ctl2, "next")
            httpx.delete(f"{ctl2.base}/sessions/{sid}", timeout=15)
            nxt = wait_state(ctl2, "next", "ready", timeout=8.0)
            assert nxt["state"] == "ready"
            assert ticket(ctl2, "victim")["state"] == "finished"
        finally:
            ctl2.kill()
    finally:
        ctl.kill()
        from conftest import cleanup_daemons

        cleanup_daemons(home)


# ---------------------------------------------------------------------------
# 8. crash before the session was even attached: recovery starts it once;
#    a definitive spawn failure releases the seat instead of sticking it
# ---------------------------------------------------------------------------
def test_recovery_starts_once_when_session_never_attached(seat_control):
    ctl = seat_control
    enroll(ctl, "ghost")
    # move the ticket to starting, then simulate a process killed before
    # attach_session() ran: no session id recorded, recover_after in the past.
    t = reservation.claim(Config(home=ctl.home).db_path, "ghost",
                          starting_grace=0.2)
    assert t["state"] == "starting" and t["session_id"] is None
    # sweeper recovery must complete the start exactly once
    view = wait_state(ctl, "ghost", "running", timeout=12.0)
    sid = view["session_id"]
    assert sid
    again = claim(ctl, "ghost").json()
    assert again["session_id"] == sid and again["state"] == "running"
    # exactly one exercise process exists for this ticket
    st = daemon_state(ctl, sid)
    assert st["pid"] and os.path.exists(f"/proc/{st['pid']}")


def test_start_failure_releases_seat(seat_control, monkeypatch):
    ctl = seat_control
    enroll(ctl, "doomed")
    enroll(ctl, "lucky")
    # force every daemon spawn to fail inside this control process
    from ptysvc import control as control_mod
    from ptysvc import supervisor

    def boom(*a, **k):
        raise RuntimeError("simulated spawn failure")

    monkeypatch.setattr(supervisor, "spawn", boom)
    monkeypatch.setattr(control_mod.supervisor, "spawn", boom)
    r = claim(ctl, "doomed")
    # the first definitive failure is a 500 with the structured error...
    assert r.status_code == 500, r.text
    detail = r.json()["detail"]
    assert detail["error"] == "start_failed"
    assert "simulated spawn failure" in detail["message"]
    # ...the ticket is terminal and has already released its seat, so the next
    # student is promoted
    lucky = wait_state(ctl, "lucky", "ready", timeout=8.0)
    assert lucky["state"] == "ready"
    # a resend returns the same definitive failure (200), never a new session
    again = claim(ctl, "doomed")
    assert again.status_code == 200 and again.json()["state"] == "failed"
    assert "simulated spawn failure" in again.json()["failure"]
    monkeypatch.undo()


# ---------------------------------------------------------------------------
# 9. seat mode gates the direct create interface behind the same limit;
#    a direct create with a valid ticket consumes its seat exactly once
# ---------------------------------------------------------------------------
def test_direct_create_requires_seat(seat_control):
    ctl = seat_control
    # without a ticket the legacy create endpoint is refused in seat mode
    r = httpx.post(f"{ctl.base}/sessions", timeout=15)
    assert r.status_code == 403 and r.json()["detail"]["error"] == "seat_required"
    enroll(ctl, "direct")
    t = ticket(ctl, "direct")
    assert t["state"] == "ready"
    r = httpx.post(f"{ctl.base}/sessions", json={"request_no": "direct"}, timeout=30)
    assert r.status_code == 201, r.text
    sid = r.json()["session_id"]
    # the ticket is now running and bound to that session
    view = ticket(ctl, "direct")
    assert view["state"] == "running" and view["session_id"] == sid
    # a second direct create with the same ticket never starts another session
    r2 = httpx.post(f"{ctl.base}/sessions", json={"request_no": "direct"}, timeout=30)
    assert r2.status_code == 201
    assert r2.json()["session_id"] == sid
    # while occupied, a second student cannot get a seat
    enroll(ctl, "outside")
    assert ticket(ctl, "outside")["state"] == "waiting"


# ---------------------------------------------------------------------------
# 10. a transiently unreachable daemon never releases the seat early
# ---------------------------------------------------------------------------
def test_unreachable_daemon_keeps_seat(seat_control):
    ctl = seat_control
    enroll(ctl, "keep")
    body = claim(ctl, "keep").json()
    sid = body["session_id"]
    assert body["state"] == "running"
    # remove the daemon socket to simulate transient unreachability; the
    # durable state still says "running", so the seat must stay occupied
    sock = Config(home=ctl.home).socket_path(sid)
    os.rename(sock, sock + ".hidden")
    try:
        time.sleep(1.2)  # several sweeper ticks pass
        view = ticket(ctl, "keep")
        assert view["state"] == "running", view
        occ = httpx.get(f"{ctl.base}/healthz", timeout=10).json()["seats"]
        assert occ["seats_used"] == 1
    finally:
        os.rename(sock + ".hidden", sock)
    # the control plane reconnects (restarting the daemon in resume mode) and
    # the ticket stays running on the same session
    recovered = wait_state(ctl, "keep", "running", timeout=12.0)
    assert recovered["session_id"] == sid


# ---------------------------------------------------------------------------
# 11. state reporting distinguishes every lifecycle state
# ---------------------------------------------------------------------------
def test_ticket_states_are_distinguishable(seat_control):
    ctl = seat_control
    enroll(ctl, "s-ready")
    enroll(ctl, "s-waiting")
    enroll(ctl, "s-cancel")
    cancel(ctl, "s-cancel")
    ready = ticket(ctl, "s-ready")
    waiting = ticket(ctl, "s-waiting")
    cancelled = ticket(ctl, "s-cancel")
    assert ready["state"] == "ready" and ready["deadline"]
    assert waiting["state"] == "waiting" and waiting["deadline"] is None
    assert cancelled["state"] == "cancelled"
    starting = claim(ctl, "s-ready").json()
    assert starting["state"] == "running"       # start completes within the call
    assert starting["session_id"] and starting["ws_url"]
    listing = httpx.get(f"{ctl.base}/tickets", timeout=10).json()
    states = {t["request_no"]: t["state"] for t in listing["tickets"]}
    assert states["s-ready"] == "running"
    assert states["s-waiting"] == "waiting"
    assert states["s-cancel"] == "cancelled"
    assert listing["occupancy"]["seats_used"] == 1


# ---------------------------------------------------------------------------
# 12. mismatched seat configuration across control processes is rejected,
#     and reservations survive a control restart unchanged
# ---------------------------------------------------------------------------
def test_config_pinned_and_state_survives_restart(tmp_path):
    import subprocess
    import sys

    home = str(tmp_path / "home")
    os.makedirs(home)
    ctl = SeatControlProcess(home, seat_count=2, claim_timeout=5.0)
    ctl.start()
    try:
        a = enroll(ctl, "persist-1")
        b = enroll(ctl, "persist-2")
        c = enroll(ctl, "persist-3")
        assert ticket(ctl, "persist-1")["state"] == "ready"
        assert ticket(ctl, "persist-2")["state"] == "ready"
        assert ticket(ctl, "persist-3")["state"] == "waiting"
        ctl.kill()

        # a process with different seat settings must refuse to share the home
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        port = SeatControlProcess(home).port
        env = dict(os.environ)
        env.update({
            "PYTHONPATH": root,
            "PTYSVC_SEAT_MODE": "1",
            "PTYSVC_SEAT_COUNT": "3",          # pinned value is 2
            "PTYSVC_SEAT_CLAIM_TIMEOUT": "5.0",
        })
        proc = subprocess.run(
            [sys.executable, "-m", "ptysvc.control", "--home", home,
             "--port", str(port), "--host", "127.0.0.1"],
            env=env, cwd=root, capture_output=True, text=True, timeout=20)
        assert proc.returncode != 0, "mismatched config must not start a server"
        assert "config_mismatch" in proc.stderr, proc.stderr

        # a process with identical settings resumes with every ticket intact
        same = SeatControlProcess(home, seat_count=2, claim_timeout=5.0)
        same.start()
        try:
            assert ticket(same, "persist-1")["ticket_id"] == a["ticket_id"]
            assert ticket(same, "persist-2")["ticket_id"] == b["ticket_id"]
            assert ticket(same, "persist-3")["state"] == "waiting"
            occ = httpx.get(f"{same.base}/healthz", timeout=10).json()["seats"]
            assert occ["seat_count"] == 2 and occ["seats_used"] == 2
        finally:
            same.kill()
    finally:
        ctl.kill()
        from conftest import cleanup_daemons

        cleanup_daemons(home)
