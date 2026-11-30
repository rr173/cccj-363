"""Practice-seat reservations: durable ticket/seat state shared by every
control process working on one service directory (``--home``).

All authoritative state lives in the shared SQLite catalogue (WAL mode,
``BEGIN IMMEDIATE`` transactions), so any number of control processes may run
concurrently and may be killed at any instant: the on-disk state is always
self-consistent and a restarted process simply takes over.

Ticket lifecycle
----------------
``waiting``   enrolment accepted, no free seat yet (no claim deadline)
``ready``     a seat was assigned; the student must claim within the timeout
``starting``  claim accepted, the exercise session is being (or must be)
              started; still occupies the seat
``running``   the exercise is running; the seat stays occupied until the
              session has demonstrably ended (or the start failed)
``expired``   a ``ready`` ticket was not claimed in time (terminal)
``cancelled`` cancelled by the client while waiting or ready (terminal)
``failed``    the exercise could not be started (terminal; seat released)
``finished``  the exercise ended and its tail was drained (terminal; seat
              released)

Only ``ready`` tickets carry a deadline.  Seats are occupied by tickets in
``ready``/``starting``/``running``; allocation is strictly by server-side
enrolment order (``position``).
"""

from __future__ import annotations

import sqlite3
import time
from dataclasses import dataclass

from . import catalog

WAITING = "waiting"
READY = "ready"
STARTING = "starting"
RUNNING = "running"
EXPIRED = "expired"
CANCELLED = "cancelled"
FAILED = "failed"
FINISHED = "finished"

# States that currently hold a seat.
OCCUPYING = (READY, STARTING, RUNNING)
# States from which a client may still cancel.
CANCELLABLE = (WAITING, READY)

SCHEMA = """
CREATE TABLE IF NOT EXISTS seat_config (
    id            INTEGER PRIMARY KEY CHECK (id = 1),
    seat_mode     INTEGER NOT NULL,
    seat_count    INTEGER NOT NULL,
    claim_timeout REAL NOT NULL,
    updated_at    REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS tickets (
    ticket_id     TEXT PRIMARY KEY,
    request_no    TEXT NOT NULL UNIQUE,
    state         TEXT NOT NULL,
    position      INTEGER NOT NULL,
    created_at    REAL NOT NULL,
    ready_at      REAL,
    deadline      REAL,
    claimed_at    REAL,
    session_id    TEXT,
    failure       TEXT,
    recover_after REAL
);
CREATE INDEX IF NOT EXISTS idx_tickets_state_pos ON tickets(state, position);
"""


class SeatError(Exception):
    """Client-visible reservation error; ``status`` is the HTTP status."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message


@dataclass(frozen=True)
class SeatConfig:
    seat_mode: bool
    seat_count: int
    claim_timeout: float

    def as_row(self) -> tuple[int, int, float]:
        return (int(self.seat_mode), int(self.seat_count), float(self.claim_timeout))


def _connect(db_path: str) -> sqlite3.Connection:
    return catalog.connect(db_path)


def init(db_path: str, cfg: SeatConfig) -> SeatConfig:
    """Create the reservation tables and pin the shared seat configuration.

    The configuration belongs to the service directory, not to one process:
    the first control process to start pins it; every later process must use
    the same values, otherwise it refuses to start instead of silently
    changing the seat pool the others are sharing.
    """
    conn = _connect(db_path)
    try:
        conn.executescript(SCHEMA)
        row = conn.execute(
            "SELECT seat_mode, seat_count, claim_timeout FROM seat_config WHERE id=1"
        ).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO seat_config(id, seat_mode, seat_count, claim_timeout, updated_at)"
                " VALUES(1,?,?,?,?)",
                (int(cfg.seat_mode), cfg.seat_count, cfg.claim_timeout, time.time()),
            )
            conn.commit()
            return cfg
        stored = SeatConfig(bool(row[0]), int(row[1]), float(row[2]))
        if stored != cfg:
            raise SeatError(
                500, "config_mismatch",
                "seat configuration differs from the one already pinned in "
                f"{db_path}: stored={stored}, configured={cfg}. All control "
                "processes on one service directory must use identical seat "
                "settings.",
            )
        return stored
    finally:
        conn.close()


def get_config(db_path: str) -> SeatConfig | None:
    try:
        conn = _connect(db_path)
    except sqlite3.Error:
        return None
    try:
        row = conn.execute(
            "SELECT seat_mode, seat_count, claim_timeout FROM seat_config WHERE id=1"
        ).fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    if row is None:
        return None
    return SeatConfig(bool(row[0]), int(row[1]), float(row[2]))


# ---------------------------------------------------------------------------
# Row (de)serialisation
# ---------------------------------------------------------------------------
def _row_to_dict(row: sqlite3.Row | tuple) -> dict:
    cols = ("ticket_id", "request_no", "state", "position", "created_at",
            "ready_at", "deadline", "claimed_at", "session_id", "failure",
            "recover_after")
    return dict(zip(cols, row))


def public_view(t: dict, now: float | None = None) -> dict:
    """The JSON representation returned by the HTTP API."""
    now = time.time() if now is None else now
    out = {
        "ticket_id": t["ticket_id"],
        "request_no": t["request_no"],
        "state": t["state"],
        "position": t["position"],
        "session_id": t["session_id"],
        "failure": t["failure"],
        "created_at": t["created_at"],
        "ready_at": t["ready_at"],
        "claimed_at": t["claimed_at"],
        "deadline": t["deadline"],
    }
    if t["state"] == READY:
        out["seconds_remaining"] = max(0.0, float(t["deadline"]) - now)
    else:
        # Waiting tickets have no deadline by design; the field stays present
        # so clients can rely on a stable schema.
        out["seconds_remaining"] = None
    return out


# ---------------------------------------------------------------------------
# Enrol / query / cancel
# ---------------------------------------------------------------------------
def enroll(db_path: str, request_no: str, ticket_id: str) -> dict:
    """Enrol *request_no*, or return its original ticket on a repeated send.

    Repeated enrolment with the same request number is idempotent and never
    changes the ticket's position or state.  A new ticket is promoted
    immediately inside the same serialised transaction when a seat is free,
    so the HTTP response already reflects the assigned seat.  The returned
    mapping is the public view (includes the ready-ticket deadline).
    """
    conn = _connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT ticket_id, request_no, state, position, created_at, ready_at, "
            "deadline, claimed_at, session_id, failure, recover_after "
            "FROM tickets WHERE request_no=?", (request_no,)
        ).fetchone()
        if row is not None:
            conn.commit()
            return public_view(_row_to_dict(row))
        pos_row = conn.execute("SELECT COALESCE(MAX(position), 0) FROM tickets").fetchone()
        position = int(pos_row[0]) + 1
        now = time.time()
        conn.execute(
            "INSERT INTO tickets(ticket_id, request_no, state, position, created_at)"
            " VALUES(?,?,?,?,?)",
            (ticket_id, request_no, WAITING, position, now),
        )
        # Assign a seat straight away when one is free; same transaction, so
        # concurrent enrollers on other processes serialise on the seat count.
        _promote_locked(conn, _load_config(conn), now=now)
        conn.commit()
        row = conn.execute(
            "SELECT ticket_id, request_no, state, position, created_at, ready_at, "
            "deadline, claimed_at, session_id, failure, recover_after "
            "FROM tickets WHERE request_no=?", (request_no,)
        ).fetchone()
        return public_view(_row_to_dict(row))
    finally:
        conn.close()


def get_by_request(db_path: str, request_no: str) -> dict | None:
    conn = _connect(db_path)
    try:
        row = conn.execute(
            "SELECT ticket_id, request_no, state, position, created_at, ready_at, "
            "deadline, claimed_at, session_id, failure, recover_after "
            "FROM tickets WHERE request_no=?", (request_no,)
        ).fetchone()
        return _row_to_dict(row) if row else None
    finally:
        conn.close()


def get_by_id(db_path: str, ticket_id: str) -> dict | None:
    conn = _connect(db_path)
    try:
        row = conn.execute(
            "SELECT ticket_id, request_no, state, position, created_at, ready_at, "
            "deadline, claimed_at, session_id, failure, recover_after "
            "FROM tickets WHERE ticket_id=?", (ticket_id,)
        ).fetchone()
        return _row_to_dict(row) if row else None
    finally:
        conn.close()


def cancel(db_path: str, request_no: str) -> dict:
    """Cancel a waiting/ready ticket.

    Cancelling a ready ticket frees its seat inside the same transaction by
    promoting the next waiting ticket, so the released seat is never lost.
    Repeated cancellation of an already-cancelled ticket is idempotent;
    cancelling a ticket in any other state is refused.
    """
    conn = _connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        cfg = _load_config(conn)
        ticket = _fetch_locked(conn, request_no=request_no)
        if ticket is None:
            raise SeatError(404, "not_found", "no ticket for this request number")
        if ticket["state"] == CANCELLED:
            conn.commit()
            return ticket
        if ticket["state"] not in CANCELLABLE:
            raise SeatError(409, "not_cancellable",
                            f"a {ticket['state']} ticket cannot be cancelled")
        conn.execute("UPDATE tickets SET state=? WHERE ticket_id=?",
                     (CANCELLED, ticket["ticket_id"]))
        ticket["state"] = CANCELLED
        _promote_locked(conn, cfg)
        conn.commit()
        return ticket
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Claim (idempotent transition into "starting")
# ---------------------------------------------------------------------------
def claim(db_path: str, request_no: str, starting_grace: float,
          now: float | None = None) -> dict:
    """Accept a claim and move a ready ticket to ``starting``.

    Idempotent: a repeated claim after the ticket has progressed returns the
    stored ticket (including the session id or the definitive failure)
    instead of starting anything a second time.
    """
    now = time.time() if now is None else now
    conn = _connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        ticket = _fetch_locked(conn, request_no=request_no)
        if ticket is None:
            raise SeatError(404, "not_found", "no ticket for this request number")
        state = ticket["state"]
        if state == READY:
            if float(ticket["deadline"]) <= now:
                # Expire it now rather than waiting for the sweeper.
                conn.execute("UPDATE tickets SET state=? WHERE ticket_id=?",
                             (EXPIRED, ticket["ticket_id"]))
                ticket["state"] = EXPIRED
                _promote_locked(conn, _load_config(conn))
                conn.commit()
                raise SeatError(409, "expired",
                                "the claim deadline has passed; the seat was released")
            conn.execute(
                "UPDATE tickets SET state=?, claimed_at=?, recover_after=? "
                "WHERE ticket_id=?",
                (STARTING, now, now + starting_grace, ticket["ticket_id"]),
            )
            ticket["state"] = STARTING
            ticket["claimed_at"] = now
            ticket["recover_after"] = now + starting_grace
            conn.commit()
            return ticket
        if state in (STARTING, RUNNING, FINISHED, FAILED):
            # Idempotent resend: the caller lost/never got the first reply.
            conn.commit()
            return ticket
        if state == WAITING:
            raise SeatError(409, "not_ready", "this ticket has not been assigned a seat yet")
        if state == EXPIRED:
            raise SeatError(409, "expired", "this ticket expired before it was claimed")
        if state == CANCELLED:
            raise SeatError(409, "cancelled", "this ticket was cancelled")
        raise SeatError(409, "bad_state", f"cannot claim a {state} ticket")
    finally:
        conn.close()


def attach_session(db_path: str, ticket_id: str, session_id: str) -> None:
    """Record the session id while the ticket stays in ``starting``.

    The ticket only becomes ``running`` once the session is demonstrably live
    (see :func:`mark_running`); attaching first means a crash between daemon
    spawn and the readiness check is fully recoverable and cannot start a
    second exercise.
    """
    conn = _connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "UPDATE tickets SET session_id=? WHERE ticket_id=? AND state=?",
            (session_id, ticket_id, STARTING),
        )
        conn.commit()
    finally:
        conn.close()


def mark_running(db_path: str, ticket_id: str) -> bool:
    conn = _connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            "UPDATE tickets SET state=?, recover_after=NULL "
            "WHERE ticket_id=? AND state=?",
            (RUNNING, ticket_id, STARTING),
        )
        changed = cur.rowcount > 0
        conn.commit()
        return changed
    finally:
        conn.close()


def mark_failed(db_path: str, ticket_id: str, reason: str) -> None:
    """Terminal start failure; the seat is released and the queue advances."""
    conn = _connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        cfg = _load_config(conn)
        cur = conn.execute(
            "UPDATE tickets SET state=?, failure=?, recover_after=NULL "
            "WHERE ticket_id=? AND state IN (?,?)",
            (FAILED, reason[:500], ticket_id, STARTING, RUNNING),
        )
        if cur.rowcount:
            _promote_locked(conn, cfg)
        conn.commit()
    finally:
        conn.close()


def mark_finished(db_path: str, session_id: str) -> None:
    """Release the seat of the ticket owning *session_id* and advance queue."""
    conn = _connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        cfg = _load_config(conn)
        cur = conn.execute(
            "UPDATE tickets SET state=?, recover_after=NULL "
            "WHERE session_id=? AND state IN (?,?,?)",
            (FINISHED, session_id, STARTING, RUNNING, READY),
        )
        if cur.rowcount:
            _promote_locked(conn, cfg)
        conn.commit()
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Periodic sweep (runs in every live control process)
# ---------------------------------------------------------------------------
@dataclass
class Recovery:
    """A ``starting`` ticket whose owning process died before readiness."""

    ticket: dict
    session_id: str | None


@dataclass
class RunningCheck:
    """A ``running`` ticket whose session state must be re-verified."""

    ticket: dict
    session_id: str


def sweep(db_path: str, now: float | None = None) -> tuple[list[Recovery], list[RunningCheck]]:
    """Expire overdue ready tickets, promote the queue, find work to reconcile.

    Returns (starting-ticket recoveries, running-ticket checks).  The caller
    reconciles both out-of-transaction (spawn/connect to the daemon, read
    state.json) and then re-enters the state machine via
    :func:`mark_running` / :func:`mark_failed` / :func:`mark_finished`.  All
    seat accounting itself stays inside this one serialised transaction, so
    two control processes sweeping at the same instant can never
    double-allocate the last free seat.
    """
    now = time.time() if now is None else now
    conn = _connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        cfg = _load_config(conn)
        # 1. Expire ready tickets whose deadline passed.
        conn.execute(
            "UPDATE tickets SET state=? WHERE state=? AND deadline<=?",
            (EXPIRED, READY, now),
        )
        # 2. Fill every free seat from the head of the waiting queue, in
        #    enrolment order.
        _promote_locked(conn, cfg, now=now)
        # 3. Starting tickets whose owner vanished before readiness.
        rows = conn.execute(
            "SELECT ticket_id, request_no, state, position, created_at, ready_at, "
            "deadline, claimed_at, session_id, failure, recover_after "
            "FROM tickets WHERE state=? AND recover_after IS NOT NULL "
            "AND recover_after<=? ORDER BY position",
            (STARTING, now),
        ).fetchall()
        recoveries = [Recovery(_row_to_dict(r), _row_to_dict(r)["session_id"])
                      for r in rows]
        # 4. Running tickets: the control plane only releases a seat on a
        #    durable, unambiguous end signal.  Re-verifying state.json here
        #    covers sessions that exited while nobody was watching over a
        #    WebSocket; transient daemon unreachability does not qualify.
        rows = conn.execute(
            "SELECT ticket_id, request_no, state, position, created_at, ready_at, "
            "deadline, claimed_at, session_id, failure, recover_after "
            "FROM tickets WHERE state=? AND session_id IS NOT NULL ORDER BY position",
            (RUNNING,),
        ).fetchall()
        checks = [RunningCheck(_row_to_dict(r), _row_to_dict(r)["session_id"])
                  for r in rows]
        conn.commit()
        return recoveries, checks
    finally:
        conn.close()


def occupancy(db_path: str) -> dict:
    """Snapshot used for health reporting and tests."""
    conn = _connect(db_path)
    try:
        cfg = _load_config(conn)
        placeholders = ",".join("?" for _ in OCCUPYING)
        rows = conn.execute(
            f"SELECT state, COUNT(*) FROM tickets WHERE state IN ({placeholders}) "
            f"GROUP BY state", OCCUPYING,
        ).fetchall()
        by_state = {state: 0 for state in OCCUPYING}
        used = 0
        for state, count in rows:
            by_state[state] = count
            used += count
        waiting = conn.execute(
            "SELECT COUNT(*) FROM tickets WHERE state=?", (WAITING,)
        ).fetchone()[0]
        return {
            "seat_mode": cfg.seat_mode,
            "seat_count": cfg.seat_count,
            "seats_used": used,
            "seats_free": max(0, cfg.seat_count - used),
            "waiting": waiting,
            "by_state": by_state,
        }
    finally:
        conn.close()


def list_tickets(db_path: str, limit: int = 200) -> list[dict]:
    conn = _connect(db_path)
    try:
        rows = conn.execute(
            "SELECT ticket_id, request_no, state, position, created_at, ready_at, "
            "deadline, claimed_at, session_id, failure, recover_after "
            "FROM tickets ORDER BY position DESC LIMIT ?", (limit,),
        ).fetchall()
        return [_row_to_dict(r) for r in rows]
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Internal helpers (callers must already hold BEGIN IMMEDIATE)
# ---------------------------------------------------------------------------
def _load_config(conn: sqlite3.Connection) -> SeatConfig:
    row = conn.execute(
        "SELECT seat_mode, seat_count, claim_timeout FROM seat_config WHERE id=1"
    ).fetchone()
    if row is None:  # pragma: no cover - init() always pins a row first
        raise SeatError(500, "not_initialised", "seat configuration is not initialised")
    return SeatConfig(bool(row[0]), int(row[1]), float(row[2]))


def _fetch_locked(conn: sqlite3.Connection, *, request_no: str | None = None,
                  ticket_id: str | None = None) -> dict | None:
    if request_no is not None:
        sql = ("SELECT ticket_id, request_no, state, position, created_at, ready_at, "
               "deadline, claimed_at, session_id, failure, recover_after "
               "FROM tickets WHERE request_no=?")
        param: str = request_no
    else:
        sql = ("SELECT ticket_id, request_no, state, position, created_at, ready_at, "
               "deadline, claimed_at, session_id, failure, recover_after "
               "FROM tickets WHERE ticket_id=?")
        param = ticket_id  # type: ignore[assignment]
    row = conn.execute(sql, (param,)).fetchone()
    return _row_to_dict(row) if row else None


def _promote_locked(conn: sqlite3.Connection, cfg: SeatConfig,
                    now: float | None = None) -> int:
    """Assign free seats to the earliest waiting tickets.

    One row per seat; seat holders are exactly the ready/starting/running
    tickets.  Returns the number of promotions.  Must run inside an
    ``IMMEDIATE`` transaction so the count and the inserts are atomic across
    control processes.
    """
    now = time.time() if now is None else now
    placeholders = ",".join("?" for _ in OCCUPYING)
    used = conn.execute(
        f"SELECT COUNT(*) FROM tickets WHERE state IN ({placeholders})", OCCUPYING,
    ).fetchone()[0]
    available = cfg.seat_count - int(used)
    if available <= 0:
        return 0
    rows = conn.execute(
        "SELECT ticket_id FROM tickets WHERE state=? ORDER BY position LIMIT ?",
        (WAITING, available),
    ).fetchall()
    for (tid,) in rows:
        conn.execute(
            "UPDATE tickets SET state=?, ready_at=?, deadline=? WHERE ticket_id=?",
            (READY, now, now + cfg.claim_timeout, tid),
        )
    return len(rows)
