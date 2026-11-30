"""Fast unit tests for the reservation state machine (SQLite only, no PTY).

These pin the durable ordering/expiry/concurrency rules that the HTTP
end-to-end tests in ``test_reservation.py`` exercise more expensively.
"""

from __future__ import annotations

import threading
import time

import pytest

from ptysvc import catalog, reservation


@pytest.fixture
def db(tmp_path):
    path = str(tmp_path / "catalog.db")
    catalog.init(path)
    reservation.init(path, reservation.SeatConfig(True, 2, 1.0))
    return path


def _enroll_many(db, n):
    return [reservation.enroll(db, f"req{i:02d}", f"tic{i:02d}") for i in range(n)]


def test_seats_assigned_in_enrolment_order(db):
    tickets = _enroll_many(db, 5)
    states = [t["state"] for t in tickets]
    # two seats -> first two are ready at enrolment time, rest wait, and the
    # queue position order is the server-side acceptance order.
    assert states == ["ready", "ready", "waiting", "waiting", "waiting"]
    assert [t["position"] for t in tickets] == [1, 2, 3, 4, 5]
    ready = tickets[0]
    assert ready["deadline"] is not None
    assert ready["seconds_remaining"] is not None
    assert tickets[2]["deadline"] is None and tickets[2]["seconds_remaining"] is None


def test_repeated_enrolment_returns_original_ticket(db):
    first = reservation.enroll(db, "dup", "tic-X")
    again = reservation.enroll(db, "dup", "tic-Y")  # ticket id ignored on resend
    assert again["ticket_id"] == first["ticket_id"]
    assert again["position"] == first["position"]
    assert again["state"] == first["state"]


def test_claim_expiry_promotes_next_in_order(db):
    _enroll_many(db, 4)  # req00, req01 ready; req02, req03 waiting
    time.sleep(1.05)
    # claiming the first ticket past its deadline expires it and frees a seat
    with pytest.raises(reservation.SeatError) as exc:
        reservation.claim(db, "req00", starting_grace=5)
    assert exc.value.code == "expired"
    assert reservation.get_by_request(db, "req00")["state"] == "expired"
    # the freed seat goes to the head of the queue, never out of order
    assert reservation.get_by_request(db, "req02")["state"] == "ready"
    assert reservation.get_by_request(db, "req03")["state"] == "waiting"


def test_cancel_waiting_then_ready_advances_queue(db):
    _enroll_many(db, 4)
    reservation.cancel(db, "req02")               # cancel a waiting ticket
    assert reservation.get_by_request(db, "req02")["state"] == "cancelled"
    reservation.cancel(db, "req00")               # free a ready seat
    # req01 still occupies the second seat; req03 takes the freed one
    assert reservation.get_by_request(db, "req03")["state"] == "ready"
    occ = reservation.occupancy(db)
    assert occ["seats_used"] == 2 and occ["seats_free"] == 0
    # non-cancellable states are refused
    reservation.claim(db, "req01", starting_grace=5)
    with pytest.raises(reservation.SeatError) as exc:
        reservation.cancel(db, "req01")
    assert exc.value.code == "not_cancellable"


def test_claim_is_idempotent_and_running_ticket_holds_seat(db):
    reservation.enroll(db, "r", "t-r")
    ticket = reservation.claim(db, "r", starting_grace=10)
    assert ticket["state"] == "starting"
    # resend while starting: same ticket, no second transition
    again = reservation.claim(db, "r", starting_grace=10)
    assert again["ticket_id"] == ticket["ticket_id"] and again["state"] == "starting"
    reservation.attach_session(db, "t-r", "sess-r")
    assert reservation.mark_running(db, "t-r") is True
    # mark_running is idempotent: once running it does not flip back
    assert reservation.mark_running(db, "t-r") is False
    view = reservation.get_by_request(db, "r")
    assert view["state"] == "running" and view["session_id"] == "sess-r"
    assert reservation.occupancy(db)["seats_used"] == 1


def test_finished_and_failed_release_seats(db):
    _enroll_many(db, 3)  # req00, req01 ready; req02 waiting
    t0 = reservation.claim(db, "req00", starting_grace=10)
    reservation.attach_session(db, t0["ticket_id"], "s0")
    reservation.mark_running(db, t0["ticket_id"])
    reservation.mark_finished(db, "s0")
    assert reservation.get_by_request(db, "req00")["state"] == "finished"
    assert reservation.get_by_request(db, "req02")["state"] == "ready"
    # a start failure releases the other seat too
    t1 = reservation.claim(db, "req01", starting_grace=10)
    reservation.mark_failed(db, t1["ticket_id"], "boom")
    failed = reservation.get_by_request(db, "req01")
    assert failed["state"] == "failed" and failed["failure"] == "boom"
    # no one left to promote (req02 already ready); occupancy drops
    occ = reservation.occupancy(db)
    assert occ["seats_used"] == 1


def test_sweep_reports_stuck_starting_only_after_grace(tmp_path):
    path = str(tmp_path / "catalog.db")
    catalog.init(path)
    reservation.init(path, reservation.SeatConfig(True, 1, 100.0))
    reservation.enroll(path, "stuck", "tic-stuck")
    reservation.claim(path, "stuck", starting_grace=0.2)
    # before the grace elapses the sweeper must not touch the ticket
    recoveries, _ = reservation.sweep(path)
    assert recoveries == []
    time.sleep(0.25)
    recoveries, _ = reservation.sweep(path)
    assert len(recoveries) == 1
    assert recoveries[0].ticket["ticket_id"] == "tic-stuck"


def test_concurrent_enrolment_never_overallocates(tmp_path):
    path = str(tmp_path / "catalog.db")
    catalog.init(path)
    reservation.init(path, reservation.SeatConfig(True, 1, 100.0))
    errors = []

    def worker(i):
        try:
            reservation.enroll(path, f"c{i:03d}", f"t{i:03d}")
        except Exception as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(30)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    assert not errors
    occ = reservation.occupancy(path)
    assert occ["seats_used"] == 1 and occ["waiting"] == 29
    tickets = reservation.list_tickets(path, limit=100)
    positions = sorted(t["position"] for t in tickets)
    assert positions == list(range(1, 31))


def test_concurrent_claims_single_winner(tmp_path):
    path = str(tmp_path / "catalog.db")
    catalog.init(path)
    reservation.init(path, reservation.SeatConfig(True, 1, 100.0))
    reservation.enroll(path, "only", "tic-only")
    outcome = []

    def worker():
        try:
            outcome.append(reservation.claim(path, "only", starting_grace=10)["state"])
        except reservation.SeatError as exc:
            outcome.append(exc.code)

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    # The first claim performs the transition; every concurrent resend is the
    # idempotent in-progress view, so all callers see "starting" and exactly
    # one ticket in the DB occupies the seat.
    assert outcome == ["starting"] * 10
    assert reservation.occupancy(path)["seats_used"] == 1
    assert reservation.get_by_id(path, "tic-only")["state"] == "starting"


def test_config_mismatch_is_rejected(tmp_path):
    path = str(tmp_path / "catalog.db")
    catalog.init(path)
    reservation.init(path, reservation.SeatConfig(True, 3, 10.0))
    with pytest.raises(reservation.SeatError) as exc:
        reservation.init(path, reservation.SeatConfig(True, 4, 10.0))
    assert exc.value.code == "config_mismatch"
    # identical configuration re-pins cleanly
    assert reservation.init(path, reservation.SeatConfig(True, 3, 10.0)).seat_count == 3
