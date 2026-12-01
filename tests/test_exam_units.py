"""Fast unit tests for the exam state machine (SQLite only, no PTY).

These pin the durable rules — idempotent start, conflict refusal, duplicate
receipts, deadline arbitration and exact grading — that the HTTP/PTY
end-to-end tests in ``test_exam.py`` exercise more expensively.
"""

from __future__ import annotations

import os
import threading
import time

import pytest

from ptysvc import catalog, exam


@pytest.fixture
def db(tmp_path):
    path = str(tmp_path / "catalog.db")
    catalog.init(path)
    exam.init(path)
    return path


ITEMS = {"q1": "alpha", "q2": "beta", "q3": "gamma"}


def _start(db, session="sess-1", request="req-1", deadline=None, now=None,
           items=None):
    now = time.time() if now is None else now
    return exam.start_exam(db, session, request, items or ITEMS,
                           (now + 300) if deadline is None else deadline,
                           "coach", now=now)


def _resend(db, **kwargs):
    """Resend with the *same* parameters as the original start."""
    now = kwargs.pop("now", None)
    request = kwargs.get("request", "req-1")
    session = kwargs.get("session", "sess-1")
    items = kwargs.get("items") or ITEMS
    # The stored deadline is whatever the first call used; read it back.
    view = exam.get_by_request(db, request)
    return exam.start_exam(db, session, request, items, view["deadline"],
                           "coach", now=now)


def test_start_is_idempotent_and_one_round(db):
    view, created = _start(db)
    assert created and view["status"] == "open"
    again, created2 = _resend(db)
    assert not created2
    assert again["exam_id"] == view["exam_id"]
    assert again["saved_count"] == 0
    with pytest.raises(exam.ExamError) as exc:
        _start(db, request="req-2")
    assert exc.value.code == "exam_exists"
    with pytest.raises(exam.ExamError) as exc:
        _resend(db, items={"q1": "different"})
    assert exc.value.code == "params_conflict"
    with pytest.raises(exam.ExamError) as exc:
        # the same request number cannot be reused on another session
        _start(db, session="sess-2", request="req-1")
    assert exc.value.code == "request_conflict"


def test_start_requires_future_deadline(db):
    now = time.time()
    with pytest.raises(exam.ExamError) as exc:
        _start(db, deadline=now - 1, now=now)
    assert exc.value.code == "deadline_passed"


def test_repeated_submission_returns_original_receipt(db):
    view, _ = _start(db)
    first = exam.submit(db, "sess-1", "S-1", {"q1": "alpha"})
    assert first["seq"] == 1 and not first["duplicate"]
    # same number, edited draft: the stored receipt wins, saved_count static
    again = exam.submit(db, "sess-1", "S-1", {"q1": "wrong", "q2": "beta"})
    assert again["duplicate"] and again["seq"] == 1
    assert again["answers"] == {"q1": "alpha"}
    assert exam.list_receipts(db, "sess-1")[0]["answers"] == {"q1": "alpha"}
    assert len(exam.list_receipts(db, "sess-1")) == 1
    second = exam.submit(db, "sess-1", "S-2", {"q2": "beta"})
    assert second["seq"] == 2


def test_draft_unknown_items_are_not_stored(db):
    _start(db)
    receipt = exam.submit(db, "sess-1", "S-1", {"q1": "alpha", "zzz": "x"})
    assert receipt["answers"] == {"q1": "alpha"}
    assert receipt["item_count"] == 1


def test_blank_sheet_differs_from_never_submitted(db):
    view, _ = _start(db)
    exam.submit(db, "sess-1", "S-blank", {})
    result = exam.collect(db, view["exam_id"], "coach")
    assert result["submission"]["submitted"] is True
    assert result["submission"]["submission_no"] == "S-blank"
    assert result["score"] == 0

    view2, _ = exam.start_exam(db, "sess-2", "req-2", ITEMS, time.time() + 300)
    result2 = exam.collect(db, view2["exam_id"], "coach")
    assert result2["submission"]["submitted"] is False
    assert result2["submission"]["submission_no"] is None
    assert result2["score"] == 0


def test_exact_matching_and_last_submission_wins(db):
    view, _ = _start(db)
    exam.submit(db, "sess-1", "S-1", {"q1": "alpha", "q2": "beta", "q3": "x"})
    exam.submit(db, "sess-1", "S-2", {"q1": "alpha", "q2": "BETA", "q3": "x"})
    result = exam.collect(db, view["exam_id"], "coach")
    assert result["submission"]["submission_no"] == "S-2"
    assert result["score"] == 1
    by_item = {i["item"]: i for i in result["items"]}
    assert by_item["q1"]["correct"] and by_item["q1"]["points"] == 1
    assert not by_item["q2"]["correct"]           # case-sensitive, exact
    assert by_item["q3"]["submitted"] == "x"
    assert result["max_score"] == 3


def test_deadline_collects_without_anyone_polling(db):
    now = time.time()
    view, _ = _start(db, deadline=now + 0.05, now=now)
    exam.submit(db, "sess-1", "S-1", {"q1": "alpha"}, now=now + 0.01)
    time.sleep(0.08)
    # A later process sweeping finds and freezes it.
    collected = exam.finalize_due(db)
    assert [c["exam_id"] for c in collected] == [view["exam_id"]]
    status = exam.get_by_session(db, "sess-1")
    assert status["status"] == "collected"
    assert status["collect_reason"] == "deadline"
    # A repeated sweep is a no-op.
    assert exam.finalize_due(db) == []


def test_new_submission_at_or_after_deadline_is_refused(db):
    now = time.time()
    view, _ = _start(db, deadline=now + 10, now=now)
    with pytest.raises(exam.ExamError) as exc:
        exam.submit(db, "sess-1", "S-late", {"q1": "alpha"}, now=now + 10)
    assert exc.value.code == "deadline_passed"
    status = exam.get_by_session(db, "sess-1")
    assert status["status"] == "collected"
    assert status["collect_reason"] == "deadline"


def test_early_collection_only_before_deadline(db):
    now = time.time()
    view, _ = _start(db, deadline=now + 10, now=now)
    result = exam.collect(db, view["exam_id"], "coach", now=now + 1)
    assert result["reason"] == "instructor"
    assert result["collected_by"] == "coach"
    # resend returns the same result, unchanged
    again = exam.collect(db, view["exam_id"], "coach", now=now + 2)
    assert again["reason"] == "instructor"
    assert again["collected_at"] == result["collected_at"]


def test_late_instructor_request_is_not_active_collection(db):
    now = time.time()
    view, _ = _start(db, deadline=now + 1, now=now)
    result = exam.collect(db, view["exam_id"], "coach", now=now + 5)
    assert result["reason"] == "deadline"
    assert result["collected_by"] is None


def test_collected_exam_is_frozen_against_drafts_and_retries(db):
    view, _ = _start(db)
    exam.submit(db, "sess-1", "S-1", {"q1": "alpha"})
    frozen = exam.collect(db, view["exam_id"], "coach")
    # a new number is refused, an old one is still retrievable but adds nothing
    with pytest.raises(exam.ExamError) as exc:
        exam.submit(db, "sess-1", "S-2", {"q1": "alpha", "q2": "beta"})
    assert exc.value.code == "exam_collected"
    duplicate = exam.submit(db, "sess-1", "S-1", {"q1": "changed"})
    assert duplicate["duplicate"] and duplicate["answers"] == {"q1": "alpha"}
    # result is byte-for-byte stable across repeats
    r1 = exam.result(db, view["exam_id"])
    r2 = exam.result(db, view["exam_id"])
    assert r1 == r2 == frozen
    assert r1["submission"]["submission_no"] == "S-1"


def test_concurrent_submissions_have_a_total_server_order(db):
    view, _ = _start(db)
    errors = []

    def save(i):
        try:
            exam.submit(db, "sess-1", f"S-{i}", {"q1": f"v{i}"})
        except Exception as exc:  # pragma: no cover - surfaced by the assert
            errors.append(exc)

    threads = [threading.Thread(target=save, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    receipts = exam.list_receipts(db, "sess-1")
    assert [r["seq"] for r in receipts] == list(range(1, 9))
    assert len({r["submission_no"] for r in receipts}) == 8
    result = exam.collect(db, view["exam_id"], "coach")
    # the adopted sheet is the highest server sequence, whichever thread won
    # the write lock to obtain it; never a value invented by draft order.
    last = receipts[-1]
    assert result["submission"]["submission_no"] == last["submission_no"]
    assert result["submission"]["seq"] == 8
    assert result["score"] == 0  # every value is "v<n>", none match


def test_public_view_never_leaks_expected_answers(db):
    view, _ = _start(db)
    serialised = repr(view)
    for expected in ITEMS.values():
        assert expected not in serialised
    assert "items" in view and set(view["items"]) == {"q1", "q2", "q3"}
    # ...and neither does a receipt
    receipt = exam.submit(db, "sess-1", "S-1", {"q1": "alpha"})
    assert "expected" not in repr(receipt)


def test_restart_reads_same_state(db):
    view, _ = _start(db)
    exam.submit(db, "sess-1", "S-1", {"q1": "alpha", "q2": "beta"})
    # a different connection (as a restarted process would use) sees it all
    assert exam.get_by_session(db, "sess-1")["saved_count"] == 1
    result = exam.collect(db, view["exam_id"], "coach")
    assert result["score"] == 2


def test_deadline_boundary_is_decided_by_server_clock(db):
    """A save exactly at the deadline loses; a moment before it wins."""
    now = time.time()
    view, _ = _start(db, deadline=now + 10, now=now)
    just_before = exam.submit(db, "sess-1", "in-time", {"q1": "alpha"},
                              now=now + 10 - 1e-6)
    assert just_before["seq"] == 1
    with pytest.raises(exam.ExamError) as exc:
        exam.submit(db, "sess-1", "at-deadline", {"q1": "alpha"},
                    now=now + 10)
    assert exc.value.code == "deadline_passed"
    result = exam.result(db, view["exam_id"])
    assert result["reason"] == "deadline"
    assert result["submission"]["submission_no"] == "in-time"


def test_save_and_collect_serialise_without_double_effect(db):
    """Concurrent save + collect: each accepted save gets a unique seq and the
    chosen final sheet is one of the accepted ones; nothing is invented."""
    now = time.time()
    view, _ = _start(db, deadline=now + 60, now=now)
    accepted: list[int] = []
    failures: list[str] = []
    lock = threading.Lock()

    def save(i):
        try:
            r = exam.submit(db, "sess-1", f"R-{i}", {"q1": f"v{i}"})
            with lock:
                accepted.append(r["seq"])
        except exam.ExamError as exc:
            with lock:
                failures.append(exc.code)

    def collect():
        try:
            exam.collect(db, view["exam_id"], "coach")
        except Exception as exc:  # pragma: no cover
            with lock:
                failures.append(repr(exc))

    threads = [threading.Thread(target=save, args=(i,)) for i in range(6)]
    threads.append(threading.Thread(target=collect))
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(accepted) == len(set(accepted))     # no duplicate seq
    result = exam.result(db, view["exam_id"])
    assert result["reason"] == "instructor"
    if accepted:
        assert result["submission"]["seq"] == max(accepted)
        # the adopted sheet is one of the actually accepted submissions
        receipt = exam.receipt(db, "sess-1",
                               result["submission"]["submission_no"])
        assert receipt["seq"] == result["submission"]["seq"]
    else:
        assert result["submission"]["submitted"] is False
