"""Timed terminal exams inside an existing practice session.

All authoritative exam state lives in the shared SQLite catalogue (WAL,
``BEGIN IMMEDIATE`` transactions), exactly like reservations and playback
links.  Every control process and the session daemon therefore see the same
exam, and a control process may be killed or replaced at any instant.

Life cycle
----------
``open``       started by an instructor over HTTP for one running session
``collected``  ended by the instructor, or automatically at the deadline

A session has at most one exam ("one round").  Starting is idempotent by
``request_no``: resending the same request returns the original exam, while a
different request for the same session, or the same request with different
parameters, is refused.

Answer sheets
-------------
The answer sheet is edited as a *draft* inside the preloaded exercise program
and is only sent to the server by the terminal ``save <submission_no>``
command.  A submission is accepted only when

* the complete save command was actually parsed and executed by the exercise
  process (the daemon-side channel is opened by the exercise itself), and
* the server transaction still sees the exam ``open`` and its own clock is
  strictly before the deadline.

The PTY write receipt and the line echo are *not* submission results.

Per exam, accepted submissions are numbered with a server-assigned, strictly
increasing ``seq``.  A resend of an already accepted ``submission_no`` returns
that submission's original receipt, adds no row and changes nothing — even
after the draft changed or the exam was collected.  Collection freezes the
exam and adopts the highest-``seq`` accepted submission; the result therefore
never depends on drafts, late commands, retries or which process serves it.
"""

from __future__ import annotations

import json
import math
import sqlite3
import time
import uuid

from . import catalog

OPEN = "open"
COLLECTED = "collected"

REASON_DEADLINE = "deadline"
REASON_INSTRUCTOR = "instructor"

MAX_REQUEST_NO = 200
MAX_SUBMISSION_NO = 200
MAX_ITEM_ID = 200
MAX_ITEM_VALUE = 4096
MAX_ITEMS = 2000
MAX_ANSWERS_BYTES = 512 * 1024

SCHEMA = """
CREATE TABLE IF NOT EXISTS exams (
    exam_id             TEXT PRIMARY KEY,
    request_no          TEXT NOT NULL UNIQUE,
    session_id          TEXT NOT NULL UNIQUE,
    items_json          TEXT NOT NULL,
    deadline            REAL NOT NULL,
    status              TEXT NOT NULL,
    created_at          REAL NOT NULL,
    created_by          TEXT,
    collected_at        REAL,
    collect_reason      TEXT,
    collected_by        TEXT,
    final_submission_no TEXT,
    final_seq           INTEGER
);
CREATE INDEX IF NOT EXISTS idx_exams_status_deadline ON exams(status, deadline);
CREATE TABLE IF NOT EXISTS exam_submissions (
    exam_id         TEXT NOT NULL,
    submission_no   TEXT NOT NULL,
    seq             INTEGER NOT NULL,
    received_at     REAL NOT NULL,
    answers_json    TEXT NOT NULL,
    PRIMARY KEY (exam_id, submission_no),
    UNIQUE (exam_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_exam_submissions_seq
    ON exam_submissions(exam_id, seq);
"""


class ExamError(Exception):
    """Client-visible exam error; ``status`` is the HTTP status."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


def init(db_path: str) -> None:
    conn = catalog.connect(db_path)
    try:
        conn.executescript(SCHEMA)
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Validation / canonical forms
# ---------------------------------------------------------------------------
def _validate_request_no(request_no) -> str:
    if not isinstance(request_no, str) or not request_no.strip():
        raise ExamError(400, "bad_request_no", "request_no must be a non-empty string")
    if len(request_no) > MAX_REQUEST_NO:
        raise ExamError(400, "bad_request_no", "request_no is too long")
    return request_no


def _validate_submission_no(submission_no) -> str:
    if not isinstance(submission_no, str) or not submission_no:
        raise ExamError(400, "bad_submission_no",
                        "submission_no must be a non-empty string")
    if len(submission_no) > MAX_SUBMISSION_NO:
        raise ExamError(400, "bad_submission_no", "submission_no is too long")
    if "\n" in submission_no or "\r" in submission_no:
        raise ExamError(400, "bad_submission_no",
                        "submission_no must not contain line breaks")
    return submission_no


def _validate_items(items) -> tuple[dict[str, str], str]:
    if not isinstance(items, dict) or not items:
        raise ExamError(400, "bad_items", "items must be a non-empty object")
    if len(items) > MAX_ITEMS:
        raise ExamError(400, "bad_items", "too many items")
    clean: dict[str, str] = {}
    for key, value in items.items():
        if not isinstance(key, str) or not key:
            raise ExamError(400, "bad_items", "item numbers must be non-empty strings")
        if len(key) > MAX_ITEM_ID:
            raise ExamError(400, "bad_items", "an item number is too long")
        if not isinstance(value, str):
            raise ExamError(400, "bad_items",
                            "each item's correct answer must be a string")
        if len(value) > MAX_ITEM_VALUE:
            raise ExamError(400, "bad_items", "an item's answer is too long")
        clean[key] = value
    return clean, _canonical(clean)


def _canonical(obj: dict) -> str:
    return json.dumps(obj, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"))


def _validate_deadline(deadline) -> float:
    if isinstance(deadline, bool) or not isinstance(deadline, (int, float)):
        raise ExamError(400, "bad_deadline",
                        "deadline must be an absolute unix timestamp (number)")
    value = float(deadline)
    if not math.isfinite(value):
        raise ExamError(400, "bad_deadline", "deadline must be finite")
    return value


def _validate_answers(answers) -> dict[str, str]:
    if not isinstance(answers, dict):
        raise ExamError(400, "bad_answers", "answers must be an object")
    clean: dict[str, str] = {}
    for key, value in answers.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise ExamError(400, "bad_answers",
                            "answers must map item numbers to string values")
        if len(key) > MAX_ITEM_ID or len(value) > MAX_ITEM_VALUE:
            raise ExamError(400, "bad_answers", "an answer is too long")
        clean[key] = value
    if len(_canonical(clean).encode()) > MAX_ANSWERS_BYTES:
        raise ExamError(400, "bad_answers", "answer sheet is too large")
    return clean


# ---------------------------------------------------------------------------
# Row helpers
# ---------------------------------------------------------------------------
_EXAM_COLS = ("exam_id, request_no, session_id, items_json, deadline, status, "
              "created_at, created_by, collected_at, collect_reason, "
              "collected_by, final_submission_no, final_seq")


def _exam_row(row) -> dict:
    out = dict(zip(("exam_id", "request_no", "session_id", "items_json",
                    "deadline", "status", "created_at", "created_by",
                    "collected_at", "collect_reason", "collected_by",
                    "final_submission_no", "final_seq"), row))
    out["items"] = json.loads(out.pop("items_json"))
    out["deadline"] = float(out["deadline"])
    return out


def _submission_row(row) -> dict:
    return {
        "exam_id": row[0],
        "submission_no": row[1],
        "seq": int(row[2]),
        "received_at": float(row[3]),
        "answers": json.loads(row[4]),
    }


def _submission_stats(conn, exam_id: str) -> dict:
    row = conn.execute(
        "SELECT COUNT(*), MAX(seq) FROM exam_submissions WHERE exam_id=?",
        (exam_id,),
    ).fetchone()
    last = None
    if row is not None and row[1] is not None:
        found = conn.execute(
            "SELECT submission_no FROM exam_submissions WHERE exam_id=? AND seq=?",
            (exam_id, int(row[1])),
        ).fetchone()
        last = found[0] if found else None
    return {"saved_count": int(row[0]) if row else 0,
            "last_seq": int(row[1]) if row and row[1] is not None else None,
            "last_submission_no": last}


def _fetch_exam(conn, *, exam_id: str | None = None,
                session_id: str | None = None,
                request_no: str | None = None) -> dict | None:
    if exam_id is not None:
        sql, param = f"SELECT {_EXAM_COLS} FROM exams WHERE exam_id=?", exam_id
    elif session_id is not None:
        sql, param = f"SELECT {_EXAM_COLS} FROM exams WHERE session_id=?", session_id
    else:
        sql, param = f"SELECT {_EXAM_COLS} FROM exams WHERE request_no=?", request_no
    row = conn.execute(sql, (param,)).fetchone()
    return _exam_row(row) if row else None


# ---------------------------------------------------------------------------
# Start (idempotent per request_no; one round per session)
# ---------------------------------------------------------------------------
def start_exam(db_path: str, session_id: str, request_no: str, items,
               deadline, created_by: str | None = None,
               now: float | None = None) -> tuple[dict, bool]:
    """Create the exam, or return the original one for an identical resend.

    Returns ``(exam, created)``.  Raises :class:`ExamError` for parameter
    conflicts, a second round on the same session, or a deadline that is not
    in the future.
    """
    request_no = _validate_request_no(request_no)
    clean_items, items_json = _validate_items(items)
    deadline = _validate_deadline(deadline)
    now = time.time() if now is None else now
    conn = catalog.connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        by_request = _fetch_exam(conn, request_no=request_no)
        if by_request is not None:
            if by_request["session_id"] != session_id:
                raise ExamError(409, "request_conflict",
                                "this request_no already started an exam on "
                                "another session")
            if (by_request["items"] != clean_items
                    or float(by_request["deadline"]) != deadline):
                raise ExamError(
                    409, "params_conflict",
                    "an exam with this request_no already exists with different "
                    "items or deadline")
            by_request.update(_submission_stats(conn, by_request["exam_id"]))
            conn.commit()
            return public_view(by_request), False
        existing = _fetch_exam(conn, session_id=session_id)
        if existing is not None:
            raise ExamError(409, "exam_exists",
                            "this session already has an exam (one round only)")
        if deadline <= now:
            raise ExamError(400, "deadline_passed",
                            "deadline must be in the future")
        exam_id = uuid.uuid4().hex
        try:
            conn.execute(
                "INSERT INTO exams(exam_id, request_no, session_id, items_json, "
                "deadline, status, created_at, created_by) VALUES(?,?,?,?,?,?,?,?)",
                (exam_id, request_no, session_id, items_json, deadline, OPEN,
                 now, created_by),
            )
            conn.commit()
        except sqlite3.IntegrityError as exc:
            # A concurrent process inserted first; apply the same idempotency
            # and conflict rules rather than leaking a database error.
            conn.rollback()
            by_request = _fetch_exam(conn, request_no=request_no)
            if (by_request is not None
                    and by_request["session_id"] == session_id
                    and by_request["items"] == clean_items
                    and float(by_request["deadline"]) == deadline):
                by_request.update(_submission_stats(conn, by_request["exam_id"]))
                conn.commit()
                return public_view(by_request), False
            raise ExamError(409, "exam_exists",
                            "another process started this exam concurrently") from exc
        exam = _fetch_exam(conn, exam_id=exam_id)
    finally:
        conn.close()
    assert exam is not None
    exam.update(_submission_stats_from_exam(db_path, exam["exam_id"]))
    return public_view(exam), True


def _submission_stats_from_exam(db_path: str, exam_id: str) -> dict:
    conn = catalog.connect(db_path, readonly=True)
    try:
        return _submission_stats(conn, exam_id)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Collection
# ---------------------------------------------------------------------------
def _collect_locked(conn, exam: dict, now: float, by: str | None,
                    requested_reason: str) -> dict:
    """Freeze an open exam.  Must run inside BEGIN IMMEDIATE.

    An instructor request only counts as ``instructor`` (active) when it takes
    effect before the deadline; a request that lands at/after the deadline is
    recorded as an automatic deadline collection.
    """
    reason = (REASON_DEADLINE if requested_reason == REASON_DEADLINE
              or now >= float(exam["deadline"]) else REASON_INSTRUCTOR)
    last = conn.execute(
        "SELECT submission_no, seq FROM exam_submissions WHERE exam_id=? "
        "ORDER BY seq DESC LIMIT 1", (exam["exam_id"],),
    ).fetchone()
    final_no = last[0] if last else None
    final_seq = int(last[1]) if last else None
    conn.execute(
        "UPDATE exams SET status=?, collected_at=?, collect_reason=?, "
        "collected_by=?, final_submission_no=?, final_seq=? WHERE exam_id=?",
        (COLLECTED, now, reason, by, final_no, final_seq, exam["exam_id"]),
    )
    exam.update({"status": COLLECTED, "collected_at": now,
                 "collect_reason": reason, "collected_by": by,
                 "final_submission_no": final_no, "final_seq": final_seq})
    return exam


def finalize_due(db_path: str, now: float | None = None) -> list[dict]:
    """Collect every open exam whose deadline has passed.

    Cheap on the common path: a read-only probe first, then one serialised
    write transaction.  Re-checking each row inside the transaction makes a
    concurrent collector harmless (it is a no-op on an already collected row).
    """
    now = time.time() if now is None else now
    try:
        probe = catalog.connect(db_path, readonly=True)
    except sqlite3.Error:
        return []
    try:
        due = probe.execute(
            "SELECT COUNT(*) FROM exams WHERE status=? AND deadline<=?",
            (OPEN, now),
        ).fetchone()[0]
    except sqlite3.Error:
        return []
    finally:
        probe.close()
    if not due:
        return []
    collected = []
    conn = catalog.connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        # Time is sampled once the serialising write lock is held, so the
        # deadline decision matches the commit order of racing saves.
        now = max(now, time.time())
        rows = conn.execute(
            f"SELECT {_EXAM_COLS} FROM exams WHERE status=? AND deadline<=?",
            (OPEN, now),
        ).fetchall()
        for row in rows:
            exam = _exam_row(row)
            _collect_locked(conn, exam, now, None, REASON_DEADLINE)
            collected.append(exam)
        conn.commit()
        return collected
    except sqlite3.Error:
        try:
            conn.rollback()
        except sqlite3.Error:
            pass
        return []
    finally:
        conn.close()


def collect(db_path: str, exam_id: str, by: str | None = None,
            now: float | None = None) -> dict:
    """Collect early before the deadline; idempotent once collected.

    An instructor request that lands at/after the deadline is not an *early*
    collection: the exam is then collected with the automatic deadline reason,
    because the deadline already took effect.  Committing at or after the
    deadline therefore never produces an ``instructor`` reason.
    """
    now = time.time() if now is None else now
    conn = catalog.connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        now = max(now, time.time())
        exam = _fetch_exam(conn, exam_id=exam_id)
        if exam is None:
            raise ExamError(404, "exam_not_found", "no such exam")
        if exam["status"] != COLLECTED:
            early = now < float(exam["deadline"])
            _collect_locked(conn, exam, now, by if early else None,
                            REASON_INSTRUCTOR if early else REASON_DEADLINE)
        conn.commit()
        exam.update(_submission_stats(conn, exam_id))
        return _build_result(conn, exam)
    finally:
        conn.close()


def ensure_finalized(db_path: str, exam_id: str, now: float | None = None) -> None:
    """Collect *exam_id* if it is open and its deadline has passed."""
    now = time.time() if now is None else now
    conn = catalog.connect(db_path, readonly=True)
    try:
        row = conn.execute("SELECT status, deadline FROM exams WHERE exam_id=?",
                           (exam_id,)).fetchone()
    except sqlite3.Error:
        return
    finally:
        conn.close()
    if row is not None and row[0] == OPEN and float(row[1]) <= now:
        finalize_due(db_path, now)


# ---------------------------------------------------------------------------
# Submissions
# ---------------------------------------------------------------------------
def submit(db_path: str, session_id: str, submission_no: str, answers,
           now: float | None = None) -> dict:
    """Accept one save of the whole current answer sheet.

    Called only by the session daemon when the real exercise process has
    parsed a complete ``save <submission_no>`` command.  Idempotent by
    ``submission_no``; the duplicate lookup happens before any open/deadline
    check so an old successful receipt remains retrievable forever.
    """
    submission_no = _validate_submission_no(submission_no)
    clean = _validate_answers(answers)
    conn = catalog.connect(db_path)
    try:
        # The arbitration instant is taken only once the write lock is held:
        # a save that raced a collection is decided by the order in which the
        # serialised transactions actually commit, never by request arrival.
        conn.execute("BEGIN IMMEDIATE")
        now = time.time() if now is None else now
        exam = _fetch_exam(conn, session_id=session_id)
        if exam is None:
            raise ExamError(404, "exam_not_found",
                            "this session has no exam")
        existing = conn.execute(
            "SELECT exam_id, submission_no, seq, received_at, answers_json "
            "FROM exam_submissions WHERE exam_id=? AND submission_no=?",
            (exam["exam_id"], submission_no),
        ).fetchone()
        if existing is not None:
            conn.commit()
            receipt = _receipt_from_row(exam, _submission_row(existing))
            receipt["duplicate"] = True
            return receipt
        if exam["status"] == COLLECTED:
            conn.commit()
            raise ExamError(409, "exam_collected",
                            "the exam has been collected; no new submission is "
                            "accepted")
        if now >= float(exam["deadline"]):
            _collect_locked(conn, exam, now, None, REASON_DEADLINE)
            conn.commit()
            raise ExamError(409, "deadline_passed",
                            "the deadline has passed; no new submission is "
                            "accepted")
        # The answer sheet is exactly the exam's items; unknown item numbers
        # are ignored rather than stored, and absent items stay absent.
        accepted = {k: v for k, v in clean.items() if k in exam["items"]}
        seq = int(conn.execute(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM exam_submissions WHERE exam_id=?",
            (exam["exam_id"],),
        ).fetchone()[0])
        conn.execute(
            "INSERT INTO exam_submissions(exam_id, submission_no, seq, "
            "received_at, answers_json) VALUES(?,?,?,?,?)",
            (exam["exam_id"], submission_no, seq, now, _canonical(accepted)),
        )
        conn.commit()
        row = (exam["exam_id"], submission_no, seq, now, _canonical(accepted))
        return _receipt_from_row(exam, _submission_row(row))
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Reads
# ---------------------------------------------------------------------------
def get_by_session(db_path: str, session_id: str,
                   now: float | None = None) -> dict | None:
    """Public exam status for a session (never includes expected answers).

    Reading a due exam also collects it, so no student, instructor or poller
    is required for the deadline to take effect.
    """
    now = time.time() if now is None else now
    conn = catalog.connect(db_path, readonly=True)
    try:
        exam = _fetch_exam(conn, session_id=session_id)
        if exam is None:
            return None
        exam.update(_submission_stats(conn, exam["exam_id"]))
    finally:
        conn.close()
    if exam["status"] == OPEN and float(exam["deadline"]) <= now:
        finalize_due(db_path, now)
        exam = _get_by_session_raw(db_path, session_id)
        return public_view(exam, now) if exam is not None else None
    return public_view(exam, now)


def _get_by_session_raw(db_path: str, session_id: str) -> dict | None:
    conn = catalog.connect(db_path, readonly=True)
    try:
        exam = _fetch_exam(conn, session_id=session_id)
        if exam is not None:
            exam.update(_submission_stats(conn, exam["exam_id"]))
        return exam
    finally:
        conn.close()


def get_by_request(db_path: str, request_no: str) -> dict | None:
    conn = catalog.connect(db_path, readonly=True)
    try:
        exam = _fetch_exam(conn, request_no=request_no)
        return exam
    finally:
        conn.close()


def receipt(db_path: str, session_id: str, submission_no: str) -> dict:
    conn = catalog.connect(db_path, readonly=True)
    try:
        exam = _fetch_exam(conn, session_id=session_id)
        if exam is None:
            raise ExamError(404, "exam_not_found", "this session has no exam")
        row = conn.execute(
            "SELECT exam_id, submission_no, seq, received_at, answers_json "
            "FROM exam_submissions WHERE exam_id=? AND submission_no=?",
            (exam["exam_id"], submission_no),
        ).fetchone()
        if row is None:
            raise ExamError(404, "submission_not_found",
                            "no successful submission with this number")
        return _receipt_from_row(exam, _submission_row(row))
    finally:
        conn.close()


def list_receipts(db_path: str, session_id: str) -> list[dict]:
    conn = catalog.connect(db_path, readonly=True)
    try:
        exam = _fetch_exam(conn, session_id=session_id)
        if exam is None:
            raise ExamError(404, "exam_not_found", "this session has no exam")
        rows = conn.execute(
            "SELECT exam_id, submission_no, seq, received_at, answers_json "
            "FROM exam_submissions WHERE exam_id=? ORDER BY seq",
            (exam["exam_id"],),
        ).fetchall()
        return [_receipt_from_row(exam, _submission_row(r)) for r in rows]
    finally:
        conn.close()


def _receipt_from_row(exam: dict, submission: dict) -> dict:
    return {
        "exam_id": exam["exam_id"],
        "session_id": exam["session_id"],
        "submission_no": submission["submission_no"],
        "seq": submission["seq"],
        "received_at": submission["received_at"],
        "accepted": True,
        "duplicate": False,
        "item_count": len(submission["answers"]),
        "answers": submission["answers"],
    }


def public_view(exam: dict, now: float | None = None) -> dict:
    """Status safe for students: no expected answers, no correctness."""
    now = time.time() if now is None else now
    out = {
        "exam_id": exam["exam_id"],
        "session_id": exam["session_id"],
        "status": exam["status"],
        "deadline": float(exam["deadline"]),
        "created_at": exam["created_at"],
        "items": sorted(exam["items"]),
        "item_count": len(exam["items"]),
        "saved_count": exam.get("saved_count", 0),
        "last_submission_no": exam.get("last_submission_no"),
        "last_seq": exam.get("last_seq"),
        "collected_at": exam.get("collected_at"),
        "collect_reason": exam.get("collect_reason"),
        "server_time": now,
        "seconds_remaining": (max(0.0, float(exam["deadline"]) - now)
                              if exam["status"] == OPEN else 0.0),
    }
    return out


def result(db_path: str, exam_id: str, now: float | None = None) -> dict:
    """Final instructor result; refuses (409) while the exam is still open."""
    now = time.time() if now is None else now
    ensure_finalized(db_path, exam_id, now)
    conn = catalog.connect(db_path, readonly=True)
    try:
        exam = _fetch_exam(conn, exam_id=exam_id)
        if exam is None:
            raise ExamError(404, "exam_not_found", "no such exam")
        if exam["status"] != COLLECTED:
            raise ExamError(409, "not_collected",
                            "the exam is still open; collect it first")
        exam.update(_submission_stats(conn, exam_id))
        return _build_result(conn, exam)
    finally:
        conn.close()


def _build_result(conn, exam: dict) -> dict:
    """Grade exactly: each item matching the expected short answer scores 1."""
    expected = exam["items"]
    submission = None
    if exam.get("final_submission_no") is not None:
        row = conn.execute(
            "SELECT exam_id, submission_no, seq, received_at, answers_json "
            "FROM exam_submissions WHERE exam_id=? AND submission_no=?",
            (exam["exam_id"], exam["final_submission_no"]),
        ).fetchone()
        if row is not None:
            submission = _submission_row(row)
    submitted = submission["answers"] if submission else {}
    items_out = []
    score = 0
    for item in sorted(expected):
        value = submitted.get(item)
        correct = value is not None and value == expected[item]
        points = 1 if correct else 0
        score += points
        items_out.append({
            "item": item,
            "submitted": value,
            "expected": expected[item],
            "correct": correct,
            "points": points,
        })
    stats = _submission_stats(conn, exam["exam_id"])
    return {
        "exam_id": exam["exam_id"],
        "session_id": exam["session_id"],
        "request_no": exam["request_no"],
        "status": exam["status"],
        "reason": exam["collect_reason"],
        "deadline": float(exam["deadline"]),
        "collected_at": exam["collected_at"],
        "collected_by": exam["collected_by"],
        "submission": {
            # `submitted=false` distinguishes "never saved anything" from a
            # saved blank sheet (`submitted=true` with all values null).
            "submitted": submission is not None,
            "submission_no": submission["submission_no"] if submission else None,
            "seq": submission["seq"] if submission else None,
            "received_at": submission["received_at"] if submission else None,
            "item_count": len(submission["answers"]) if submission else 0,
        },
        "items": items_out,
        "score": score,
        "max_score": len(expected),
        "total": score,
        "saved_count": stats["saved_count"],
    }
