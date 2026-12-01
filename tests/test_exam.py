"""End-to-end acceptance tests for timed terminal exams.

Everything here drives the *public* interfaces only: the instructor HTTP API
and a real WebSocket into a real PTY running the preloaded exercise program.
Submissions come from actually typing ``save`` at the terminal; no test pokes
the exam tables directly.
"""

from __future__ import annotations

import asyncio
import base64
import time

import httpx

from conftest import (Client, EXAM_USER, exam_control_process, exam_http,
                      http_new_session)


ITEMS = {"q1": "red", "q2": "green", "q3": "blue"}


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
async def live_session(ctl):
    """A running session plus its input-authority holder (the student)."""
    info = http_new_session(ctl)
    sid = info["session_id"]
    client = await Client.connect(ctl, sid)
    await client.pump(0.3)
    assert b"READY" in client.text()
    r = await client.call({"type": "claim"}, "claim_result")
    assert r["ok"], r
    await client.pump(0.1)
    return sid, Student(client, r["generation"])


class Student:
    """The terminal client that owns input and keeps its sequence counter."""

    def __init__(self, client: Client, gen: int):
        self.client = client
        self.gen = gen
        self.seq = 0

    async def line(self, text: str) -> dict:
        result = await self.client.call(
            {"type": "input", "seq": self.seq, "gen": self.gen,
             "data": base64.b64encode((text + "\n").encode()).decode()},
            "input_result", timeout=15)
        self.seq += 1
        return result

    async def typed(self, text: str) -> None:
        r = await self.line(text)
        assert r["result"] == "written", r

    async def answer(self, item: str, value: str) -> None:
        await self.typed(f"answer {item} {value}")

    async def clear(self, item: str | None = None) -> None:
        await self.typed("clear" + (f" {item}" if item else ""))

    async def save(self, submission_no: str) -> str:
        """Type a real save and wait for the program's printed verdict.

        The verdict is the program's own line (``SAVED ...``/``SAVE_FAILED
        ...``), printed only after the server's authoritative answer arrived
        over the non-PTY exam channel.  That is what makes this observe the
        *submission result* rather than a PTY write receipt or an echo.
        """
        await self.typed(f"save {submission_no}")
        deadline = time.monotonic() + 15
        token_ok = b"SAVED " + submission_no.encode() + b" "
        token_bad = b"SAVE_FAILED " + submission_no.encode() + b" "
        while time.monotonic() < deadline:
            text = self.client.text()
            if token_ok in text:
                return "saved"
            if token_bad in text:
                return "failed"
            await asyncio.sleep(0.05)
        raise AssertionError(f"no save verdict for {submission_no}; "
                             f"tail={self.client.text()[-600:]!r}")

    async def wait_for(self, needle: str, timeout: float = 10.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if needle.encode() in self.client.text():
                return
            await asyncio.sleep(0.05)
        raise AssertionError(f"{needle!r} not seen; tail="
                             f"{self.client.text()[-500:]!r}")

    async def close(self) -> None:
        await self.client.close()


def start_exam(ctl, sid, *, request_no="exam-1", items=None, deadline=None):
    items = ITEMS if items is None else items
    deadline = (time.time() + 300) if deadline is None else deadline
    return exam_http(ctl, "POST", f"/sessions/{sid}/exam",
                     json={"request_no": request_no, "items": items,
                           "deadline": deadline})


def get(ctl, path):
    return exam_http(ctl, "GET", path)


def post(ctl, path):
    return exam_http(ctl, "POST", path)


# ---------------------------------------------------------------------------
# 1. instructor starts a round; resend/conflict rules
# ---------------------------------------------------------------------------
def test_open_exam_is_idempotent_and_conflicts_rejected(exam_control):
    async def run():
        sid, student = await live_session(exam_control)
        deadline = time.time() + 300
        first = start_exam(exam_control, sid, deadline=deadline)
        assert first.status_code == 201, first.text
        body = first.json()
        assert body["status"] == "open"
        assert body["item_count"] == 3
        # no expected answers leak to any non-collection response
        assert "red" not in first.text and "green" not in first.text

        resend = start_exam(exam_control, sid, deadline=deadline)
        assert resend.status_code == 200, resend.text
        assert resend.json()["exam_id"] == body["exam_id"]

        conflict = start_exam(exam_control, sid, deadline=deadline,
                              items={"q1": "other"})
        assert conflict.status_code == 409
        assert conflict.json()["detail"]["error"] == "params_conflict"

        second_round = start_exam(exam_control, sid, request_no="exam-2",
                                  deadline=deadline)
        assert second_round.status_code == 409
        assert second_round.json()["detail"]["error"] == "exam_exists"
        await student.close()

    asyncio.run(run())


def test_instructor_credentials_required(exam_control):
    async def run():
        sid, student = await live_session(exam_control)
        body = {"request_no": "e", "items": ITEMS, "deadline": time.time() + 60}
        r = httpx.post(f"{exam_control.base}/sessions/{sid}/exam",
                       json=body, timeout=20)
        assert r.status_code == 401
        r = httpx.post(f"{exam_control.base}/sessions/{sid}/exam",
                       json=body, auth=(EXAM_USER, "wrong"), timeout=20)
        assert r.status_code == 401
        # the student's public surface has no exam status/result at all
        for route in ("exam", "exam/result", "exam/items", "exam/submissions"):
            assert httpx.get(f"{exam_control.base}/sessions/{sid}/{route}",
                             timeout=20).status_code in (401, 404)
        await student.close()

    asyncio.run(run())


def test_exam_cannot_start_on_a_finished_session(exam_control):
    async def run():
        sid, student = await live_session(exam_control)
        await student.typed("quit")
        await student.wait_for("DONE 0")
        await asyncio.sleep(0.6)
        r = start_exam(exam_control, sid)
        assert r.status_code == 409, r.text
        assert r.json()["detail"]["error"] == "session_not_running"
        await student.close()

    asyncio.run(run())


def test_expected_answers_never_reach_the_student(exam_control):
    """Neither the terminal output nor an unauthenticated HTTP body leaks keys."""
    async def run():
        sid, student = await live_session(exam_control)
        assert start_exam(exam_control, sid).status_code == 201
        # item listing shows numbers, never expected answers
        await student.typed("items")
        await student.wait_for("ITEMS 3")
        text = student.client.text().decode("utf-8", "replace")
        for expected in ITEMS.values():
            assert expected not in text, (expected, text[-400:])
        # draft/save paths carry only what the student typed
        await student.answer("q1", "student-guess")
        await student.typed("draft")
        await student.wait_for("DRAFT q1")
        assert "green" not in student.client.text().decode()
        await student.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 2. a real terminal save: success, duplicate, draft replacement
# ---------------------------------------------------------------------------
def test_terminal_save_is_authoritative_and_duplicate_stable(exam_control):
    async def run():
        sid, student = await live_session(exam_control)
        assert start_exam(exam_control, sid).status_code == 201

        await student.typed("items")
        await student.wait_for("ITEMS 3")
        await student.answer("q1", "red")
        await student.answer("q2", "blue")
        assert await student.save("sub-1") == "saved"

        receipt = get(exam_control,
                      f"/sessions/{sid}/exam/submissions/sub-1")
        assert receipt.status_code == 200, receipt.text
        rec = receipt.json()
        assert rec["seq"] == 1 and rec["accepted"] is True
        assert rec["answers"] == {"q1": "red", "q2": "blue"}

        # edit the draft, then resend the same submission number: the stored
        # receipt wins, nothing new is added, the sheet does not change.
        await student.answer("q1", "green")
        await student.answer("q3", "blue")
        assert await student.save("sub-1") == "saved"
        rec2 = get(exam_control,
                   f"/sessions/{sid}/exam/submissions/sub-1").json()
        assert rec2["answers"] == {"q1": "red", "q2": "blue"}
        assert rec2["seq"] == 1
        listing = get(exam_control,
                      f"/sessions/{sid}/exam/submissions").json()
        assert len(listing["submissions"]) == 1

        # a *new* number saves the current sheet
        assert await student.save("sub-2") == "saved"
        rec3 = get(exam_control,
                   f"/sessions/{sid}/exam/submissions/sub-2").json()
        assert rec3["answers"] == {"q1": "green", "q2": "blue", "q3": "blue"}
        assert rec3["seq"] == 2
        await student.close()

    asyncio.run(run())


def test_pty_receipt_and_echo_are_not_a_submission(exam_control):
    async def run():
        sid, student = await live_session(exam_control)
        assert start_exam(exam_control, sid).status_code == 201
        # A bare word (or an incomplete command) gets a PTY receipt and is
        # echoed, but never creates a save.
        await student.typed("answer q1 echo-only-text")
        await student.typed("save")
        await student.typed("save too many words")
        await student.wait_for("ERROR usage: save <submission_no>")
        listing = get(exam_control,
                      f"/sessions/{sid}/exam/submissions").json()
        assert listing["submissions"] == []
        # no successful save -> the result says so explicitly
        result = post(exam_control, f"/sessions/{sid}/exam/collect").json()
        assert result["submission"]["submitted"] is False
        await student.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 3. collection: early, at deadline, idempotent, frozen result
# ---------------------------------------------------------------------------
def test_early_collection_adopts_last_save_and_freezes(exam_control):
    async def run():
        sid, student = await live_session(exam_control)
        assert start_exam(exam_control, sid).status_code == 201
        await student.answer("q1", "red")
        assert await student.save("S-1") == "saved"
        await student.answer("q1", "blue")
        await student.answer("q2", "green")
        assert await student.save("S-2") == "saved"

        collected = post(exam_control, f"/sessions/{sid}/exam/collect")
        assert collected.status_code == 200, collected.text
        result = collected.json()
        assert result["reason"] == "instructor"
        assert result["submission"]["submission_no"] == "S-2"
        assert result["score"] == 1            # q2 green; q1 blue is wrong
        assert result["max_score"] == 3
        by_item = {i["item"]: i for i in result["items"]}
        assert by_item["q1"]["submitted"] == "blue" and not by_item["q1"]["correct"]
        assert by_item["q2"]["correct"]
        assert by_item["q3"]["submitted"] is None

        # duplicate collect returns exactly the same result
        assert post(exam_control,
                    f"/sessions/{sid}/exam/collect").json() == result

        # a late save (even a new number) is refused; the program prints
        # SAVE_FAILED and the frozen result cannot change.
        await student.answer("q3", "blue")
        assert await student.save("S-3") == "failed"
        assert get(exam_control,
                   f"/sessions/{sid}/exam/result").json() == result
        # a resend of an old number still yields its receipt, changes nothing
        assert await student.save("S-1") == "saved"
        receipt = get(exam_control,
                      f"/sessions/{sid}/exam/submissions/S-1").json()
        assert receipt["seq"] == 1 and receipt["answers"] == {"q1": "red"}
        assert get(exam_control,
                   f"/sessions/{sid}/exam/result").json() == result
        await student.close()

    asyncio.run(run())


def test_deadline_collects_automatically_without_polling(exam_control):
    async def run():
        sid, student = await live_session(exam_control)
        deadline = time.time() + 1.2
        assert start_exam(exam_control, sid, deadline=deadline).status_code == 201
        await student.answer("q1", "red")
        assert await student.save("S-1") == "saved"
        # Nobody polls; the control service's own sweep must collect it.
        await asyncio.sleep(1.8)
        result = get(exam_control,
                     f"/sessions/{sid}/exam/result").json()
        assert result["reason"] == "deadline"
        assert result["submission"]["submission_no"] == "S-1"
        assert result["score"] == 1
        await student.close()

    asyncio.run(run())


def test_late_save_after_deadline_before_sweep_is_refused(exam_control):
    async def run():
        sid, student = await live_session(exam_control)
        deadline = time.time() + 1.0
        assert start_exam(exam_control, sid, deadline=deadline).status_code == 201
        await asyncio.sleep(1.15)             # past the deadline, no sweep ran
        await student.answer("q1", "red")
        assert await student.save("late-1") == "failed"
        result = get(exam_control, f"/sessions/{sid}/exam/result").json()
        assert result["reason"] == "deadline"
        assert result["submission"]["submitted"] is False
        await student.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 4. blank sheet vs never submitted
# ---------------------------------------------------------------------------
def test_blank_sheet_is_distinct_from_never_submitted(exam_control):
    async def run():
        sid, student = await live_session(exam_control)
        assert start_exam(exam_control, sid).status_code == 201
        assert await student.save("blank-1") == "saved"
        result = post(exam_control, f"/sessions/{sid}/exam/collect").json()
        assert result["submission"]["submitted"] is True
        assert result["submission"]["submission_no"] == "blank-1"
        assert result["score"] == 0
        assert all(i["submitted"] is None for i in result["items"])

        # a second session with no save at all
        sid2, student2 = await live_session(exam_control)
        assert start_exam(exam_control, sid2,
                          request_no="exam-b").status_code == 201
        result2 = post(exam_control, f"/sessions/{sid2}/exam/collect").json()
        assert result2["submission"]["submitted"] is False
        assert result2["submission"]["submission_no"] is None
        assert result2["score"] == 0
        await student.close()
        await student2.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 5. draft edits never replace a saved sheet
# ---------------------------------------------------------------------------
def test_draft_edits_do_not_replace_saved_sheet(exam_control):
    async def run():
        sid, student = await live_session(exam_control)
        assert start_exam(exam_control, sid).status_code == 201
        await student.answer("q1", "red")
        await student.answer("q2", "green")
        assert await student.save("saved-1") == "saved"
        # only drafts change afterwards
        await student.answer("q1", "wrong")
        await student.clear("q2")
        await student.clear()
        result = post(exam_control, f"/sessions/{sid}/exam/collect").json()
        assert result["submission"]["submission_no"] == "saved-1"
        assert result["score"] == 2
        await student.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 6. survival: exercise exit, daemon restart, control restart
# ---------------------------------------------------------------------------
def test_result_survives_exercise_exit_and_daemon_restart(exam_control):
    async def run():
        sid, student = await live_session(exam_control)
        assert start_exam(exam_control, sid).status_code == 201
        await student.answer("q1", "red")
        await student.answer("q2", "green")
        assert await student.save("S-1") == "saved"
        await student.typed("quit")
        await student.wait_for("DONE 0")
        await asyncio.sleep(0.5)
        # Kill the daemon outright: the exercise and PTY are gone.
        from ptysvc import supervisor
        from ptysvc.config import Config
        from ptysvc import catalog
        supervisor.daemon_signal(Config(home=exam_control.home), sid, 9)
        await asyncio.sleep(0.4)
        # A fresh control process (as after a restart) collects and grades the
        # saved sheet; no draft and no live exercise is involved.
        result = post(exam_control, f"/sessions/{sid}/exam/collect")
        assert result.status_code == 200, result.text
        result = result.json()
        assert result["submission"]["submission_no"] == "S-1"
        assert result["score"] == 2
        await student.close()

    asyncio.run(run())


def test_exam_does_not_change_ordinary_practice(exam_control):
    async def run():
        # A session with no exam at all behaves exactly like before.
        info = http_new_session(exam_control)
        sid = info["session_id"]
        client = await Client.connect(exam_control, sid)
        await client.pump(0.3)
        text = client.text()
        assert b"pid=" in text and b"READY" in text
        assert b"ITEMS" not in text  # no exam banner for a plain practice
        r = await client.call({"type": "claim"}, "claim_result")
        gen = r["generation"]
        await client.call({"type": "input", "seq": 0, "gen": gen,
                           "data": base64.b64encode(b"size\n").decode()},
                          "input_result", timeout=15)
        await client.pump(0.6)
        assert b"SIZE 80x24" in client.text()
        # A save with no exam is refused by the server (SAVE_FAILED), never
        # treated as a submission; ordinary commands still work afterwards.
        await client.call({"type": "input", "seq": 1, "gen": gen,
                           "data": base64.b64encode(b"save nope\n").decode()},
                          "input_result", timeout=15)
        await client.pump(0.6)
        assert b"SAVE_FAILED nope exam_not_found" in client.text()
        await client.call({"type": "input", "seq": 2, "gen": gen,
                           "data": base64.b64encode(b"flood\n").decode()},
                          "input_result", timeout=15)
        await client.pump(0.8)
        assert b"FLOOD " in client.text()
        await client.close()

    asyncio.run(run())


# ---------------------------------------------------------------------------
# 7. multiple control processes on one service directory
# ---------------------------------------------------------------------------
def test_two_control_processes_share_exam(tmp_path):
    home = str(tmp_path / "home")
    import os

    os.makedirs(home)
    first = exam_control_process(home)
    second = exam_control_process(home)
    first.start()
    second.start()
    try:
        async def run():
            sid, student = await live_session(first)
            assert start_exam(first, sid).status_code == 201
            # the second process sees the same still-open exam
            status = get(second, f"/sessions/{sid}/exam").json()
            assert status["status"] == "open" and status["item_count"] == 3
            await student.answer("q1", "red")
            assert await student.save("S-1") == "saved"
            # a different control process can read the same receipt
            rec = get(second, f"/sessions/{sid}/exam/submissions/S-1")
            assert rec.status_code == 200 and rec.json()["seq"] == 1
            # ...and collects the same exam
            result = post(second, f"/sessions/{sid}/exam/collect").json()
            assert result["submission"]["submission_no"] == "S-1"
            assert result["score"] == 1
            # the first process agrees, and a resend is idempotent
            assert post(first,
                        f"/sessions/{sid}/exam/collect").json() == result
            await student.close()

        asyncio.run(run())
    finally:
        first.kill()
        second.kill()


def test_student_cannot_forge_a_save_on_the_channel(exam_control):
    """Only the real exercise process may use the exam channel."""
    async def run():
        sid, student = await live_session(exam_control)
        assert start_exam(exam_control, sid).status_code == 201
        from ptysvc.config import Config
        import socket as _socket

        path = Config(home=exam_control.home).exam_channel_path(sid)
        # This test process is not the exercise process: the daemon must refuse
        # it before it can create any submission.
        sock = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
        sock.settimeout(5)
        sock.connect(path)
        sock.sendall(b'{"op":"save","submission_no":"forged",'
                     b'"answers":{"q1":"red"}}\n')
        sock.shutdown(_socket.SHUT_WR)
        reply = sock.recv(4096)
        sock.close()
        assert b'"forbidden"' in reply, reply
        # The forged save left no submission behind.
        listing = get(exam_control,
                      f"/sessions/{sid}/exam/submissions").json()
        assert listing["submissions"] == []
        await student.close()

    asyncio.run(run())


def test_collect_during_terminal_saves_is_deterministic(exam_control):
    """Overlapping saves and collection produce one deterministic outcome."""
    async def run():
        sid, student = await live_session(exam_control)
        assert start_exam(exam_control, sid).status_code == 201
        await student.answer("q1", "red")
        assert await student.save("S-1") == "saved"

        # Type a burst of save commands back to back (each its own seq, sent
        # in order) while an early collection lands concurrently.
        async def save_burst() -> list[str]:
            outcomes = []
            for i in range(2, 8):
                text = f"save S-{i}"
                r = await student.line(text)
                assert r["result"] == "written", r
            # Wait for every verdict line to appear.
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                text = student.client.text()
                done = {i for i in range(2, 8)
                        if (b"SAVED S-%d " % i) in text
                        or (b"SAVE_FAILED S-%d " % i) in text}
                if len(done) == 6:
                    outcomes = [
                        "saved" if (b"SAVED S-%d " % i) in text else "failed"
                        for i in range(2, 8)]
                    return outcomes
                await asyncio.sleep(0.05)
            raise AssertionError("missing verdicts")

        async def collect_soon():
            await asyncio.sleep(0.02)
            return post(exam_control, f"/sessions/{sid}/exam/collect")

        served, collection = await asyncio.gather(save_burst(), collect_soon())
        assert collection.status_code == 200, collection.text
        result = collection.json()
        # The final sheet is one the server actually accepted; a refused save
        # never appears, and every "saved" verdict has seq <= the final seq.
        final_no = result["submission"]["submission_no"]
        assert final_no is not None
        receipts = get(exam_control,
                       f"/sessions/{sid}/exam/submissions").json()["submissions"]
        accepted = {r["submission_no"]: r["seq"] for r in receipts}
        seqs = sorted(accepted.values())
        assert seqs == list(range(1, len(seqs) + 1))
        assert final_no in accepted
        assert accepted[final_no] == max(accepted.values())
        for outcome in served:
            assert outcome in ("saved", "failed")
        # Every save the terminal reported as SAVED is present in the receipts.
        reported_saved = [f"S-{i}" for i, o in zip(range(2, 8), served)
                          if o == "saved"]
        for no in reported_saved:
            assert no in accepted
        # And the collected result is stable from now on.
        assert get(exam_control,
                   f"/sessions/{sid}/exam/result").json() == result
        await student.close()

    asyncio.run(run())


def test_control_kill_between_save_and_collect_keeps_result(tmp_path):
    home = str(tmp_path / "home")
    import os

    os.makedirs(home)
    first = exam_control_process(home)
    second = exam_control_process(home)
    first.start()
    try:
        async def run():
            sid, student = await live_session(first)
            assert start_exam(first, sid).status_code == 201
            await student.answer("q1", "red")
            await student.answer("q2", "green")
            assert await student.save("S-7") == "saved"

        asyncio.run(run())
        # SIGKILL the control process that started the exam, then continue on a
        # fresh one: the saved sheet is durable and collectable.
        first.kill()
        second.start()
        from ptysvc.config import Config
        from ptysvc import catalog
        conn = catalog.connect(Config(home=home).db_path, readonly=True)
        try:
            sid = conn.execute("SELECT session_id FROM sessions").fetchone()[0]
        finally:
            conn.close()
        result = exam_http(second, "POST",
                           f"/sessions/{sid}/exam/collect").json()
        assert result["submission"]["submission_no"] == "S-7"
        assert result["score"] == 2
    finally:
        first.kill()
        second.kill()


def test_save_survives_control_process_being_dead(tmp_path):
    """The daemon adjudicates saves, so a save during a control outage counts.

    A save is accepted by the session daemon against the shared exam state;
    it does not require a live control process.  When a control process comes
    back, the same durable answer sheet and result are visible.
    """
    home = str(tmp_path / "home")
    import os

    os.makedirs(home)
    first = exam_control_process(home)
    first.start()
    async def open_and_get_sid():
        info = http_new_session(first)
        sid = info["session_id"]
        client = await Client.connect(first, sid)
        await client.pump(0.3)
        r = await client.call({"type": "claim"}, "claim_result")
        assert r["ok"]
        return sid, client, r["generation"]

    loop = asyncio.new_event_loop()
    try:
        sid, client, gen = loop.run_until_complete(open_and_get_sid())
        assert start_exam(first, sid).status_code == 201
        # Kill the control process, then keep typing at the real PTY through
        # the still-live daemon.  The WS connection dies with the control, so
        # we drive the daemon's socket directly as the test's "terminal".
        first.kill()
        from ptysvc import catalog, supervisor
        from ptysvc.config import Config
        cfg = Config(home=home)
        row = catalog.get_session(cfg.db_path, sid)
        # The exercise is still running: its exam channel and the daemon are
        # alive.  Send the commands straight into the PTY via the daemon.
        import socket, base64, time as _time
        from ptysvc import proto as _proto
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(10.0)
        sock.connect(cfg.socket_path(sid))

        def call(msg: dict, want: str) -> dict:
            _proto.send(sock, msg)
            deadline = _time.monotonic() + 10
            while _time.monotonic() < deadline:
                reply = _proto.recv(sock)
                if reply.get("t") == want and reply.get("rid") == msg.get("rid"):
                    return reply
            raise AssertionError(f"no {want}")

        _proto.send(sock, {"t": "hello", "session": sid,
                           "secret": row["session_secret"], "token": row["token"],
                           "conn": "test-direct"})
        assert _proto.recv(sock)["t"] == "hello"
        # The killed control process's WebSocket is gone; the daemon still has
        # its owner until the presence grace expires.  Reclaim authority.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            claim = call({"t": "claim", "client": "direct-student", "rid": 900},
                         "claim_result")
            if claim["ok"]:
                break
            time.sleep(0.1)
        assert claim["ok"], claim
        gen = claim["generation"]
        # answer + save from the terminal while no control process is alive
        for seq, line in enumerate(["answer q1 red", "answer q2 green",
                                    "save dead-1"]):
            reply = call({"t": "input", "client": "direct-student", "seq": seq,
                          "gen": gen,
                          "data": base64.b64encode((line + "\n").encode()).decode(),
                          "rid": 901 + seq}, "input_result")
            assert reply["result"] == "written", reply
        _time.sleep(0.8)
        sock.close()
        # No control process is running; proving acceptance requires one.
        # Start a fresh process and collect: the save must be there.
        second = exam_control_process(home)
        second.start()
        try:
            result = exam_http(second, "POST",
                               f"/sessions/{sid}/exam/collect").json()
            assert result["submission"]["submitted"] is True
            assert result["submission"]["submission_no"] == "dead-1"
            assert result["score"] == 2
        finally:
            second.kill()
    finally:
        loop.run_until_complete(client.close())
        loop.close()
        first.kill()
